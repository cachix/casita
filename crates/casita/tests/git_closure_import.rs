#![cfg(all(feature = "git", feature = "experimental"))]

use std::io::Write;
use std::process::{Command, Stdio};

use casita::ObjectKey;
use casita::experimental::{
    ClosureStatus, GitClosureImportError, GitObjectFormat, GitObjectKind, MemoryBlobStore,
    MemoryMetadataStore, MetadataStore, Repository, git_object_key,
};
use casita::import::GitClosureImport;

/// The closure witnesses this revision's imports store, declared for the
/// benchmark harness rather than inferred from what the probe measures: a
/// present built-in Git blob is complete without a witness, so imports store
/// none for one unless it was selected.
const WITNESS_POLICY: &str = "derived-blobs";

struct Source(tempfile::TempDir);
impl Source {
    fn new(format: &str) -> Self {
        let source = Self(tempfile::tempdir().unwrap());
        source.git(
            &["init", "--bare", "-q", &format!("--object-format={format}")],
            b"",
        );
        source
    }
    fn git(&self, args: &[&str], input: &[u8]) -> String {
        let mut child = Command::new("git")
            .arg("-C")
            .arg(self.0.path())
            .args(args)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(input).unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }
    fn blob(&self, bytes: &[u8]) -> String {
        self.git(&["hash-object", "-w", "--stdin"], bytes)
    }
    fn tree(&self, entries: &str) -> String {
        self.git(&["mktree", "--missing"], entries.as_bytes())
    }
    fn remove(&self, oid: &str) {
        std::fs::remove_file(
            self.0
                .path()
                .join("objects")
                .join(&oid[..2])
                .join(&oid[2..]),
        )
        .unwrap();
    }
    fn request(&self, roots: Vec<ObjectKey>) -> GitClosureImport {
        GitClosureImport::new(self.0.path().join("objects"), roots)
    }
}
fn key(format: GitObjectFormat, kind: GitObjectKind, oid: &str) -> ObjectKey {
    git_object_key(
        format,
        kind,
        data_encoding::HEXLOWER.decode(oid.as_bytes()).unwrap(),
    )
    .unwrap()
}
fn tree(oid: &str) -> ObjectKey {
    key(GitObjectFormat::Sha1, GitObjectKind::Tree, oid)
}

#[tokio::test]
async fn imports_only_selected_closures_and_repeats_without_source_access() {
    let source = Source::new("sha1");
    let blob = source.blob(b"selected");
    let unused = source.blob(b"unselected");
    let root = tree(&source.tree(&format!("100644 blob {blob}\tfile\n")));
    let repository = Repository::<MemoryBlobStore, MemoryMetadataStore>::memory().unwrap();
    let imported = repository
        .import(source.request(vec![root.clone()]))
        .await
        .unwrap();
    assert_eq!(imported.report.imported_objects, 2);
    assert_eq!(imported.report.reused_objects, 0);
    assert!(
        imported
            .reader
            .object(&key(GitObjectFormat::Sha1, GitObjectKind::Blob, &unused))
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        repository.verify_closure(&root).await.unwrap(),
        ClosureStatus::Complete { objects: 2 }
    ));
    let warm = repository
        .import(GitClosureImport::new(
            source.0.path().join("nonexistent"),
            [root.clone()],
        ))
        .await
        .unwrap();
    assert_eq!(warm.report.imported_objects, 0);
    assert_eq!(warm.report.reused_objects, 1);
    assert_eq!(warm.report.source_bytes, 0);
    use futures::TryStreamExt;
    assert!(
        repository
            .metadata()
            .snapshot()
            .await
            .unwrap()
            .roots()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .is_empty()
    );
    drop(imported);
    repository.collect().await.unwrap();
    let (_, mut payload) = warm
        .reader
        .open_payload(&key(GitObjectFormat::Sha1, GitObjectKind::Blob, &blob))
        .await
        .unwrap()
        .unwrap();
    let mut bytes = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut payload, &mut bytes)
        .await
        .unwrap();
    assert_eq!(bytes, b"selected");
}

#[tokio::test]
async fn reuses_subtrees_across_unrelated_roots_without_reading_old_source_objects() {
    let source = Source::new("sha1");
    let blob = source.blob(b"shared contents");
    let shared = source.tree(&format!("100644 blob {blob}\tfile\n"));
    let root1 = tree(&source.tree(&format!("040000 tree {shared}\tfirst\n")));
    let repository = Repository::<MemoryBlobStore, MemoryMetadataStore>::memory().unwrap();
    let first = repository
        .import(source.request(vec![root1]))
        .await
        .unwrap();
    assert_eq!(first.report.imported_objects, 3);
    source.remove(&blob);
    source.remove(&shared);
    let new = source.blob(b"new contents");
    let root2 = tree(&source.tree(&format!(
        "040000 tree {shared}\trenamed\n100755 blob {new}\tnew\n"
    )));
    let second = repository
        .import(source.request(vec![root2.clone()]))
        .await
        .unwrap();
    assert_eq!(second.report.imported_objects, 2);
    assert_eq!(second.report.reused_objects, 1);
    assert!(matches!(
        repository.verify_closure(&root2).await.unwrap(),
        ClosureStatus::Complete { objects: 4 }
    ));
}

#[tokio::test]
async fn an_existing_parent_is_not_a_complete_closure_and_can_be_repaired() {
    use casita::experimental::MetadataStore;
    let source = Source::new("sha1");
    let blob = source.blob(b"missing child");
    let oid = source.tree(&format!("100644 blob {blob}\tfile\n"));
    let root = tree(&oid);
    // Read binary tree bodies without the textual fixture helper.
    let bytes = Command::new("git")
        .arg("-C")
        .arg(source.0.path())
        .args(["cat-file", "tree", &oid])
        .output()
        .unwrap()
        .stdout;
    let repository = Repository::<MemoryBlobStore, MemoryMetadataStore>::memory().unwrap();
    let mutation = repository.mutation_session().await.unwrap();
    let staged = mutation.stage_object(root.clone(), &bytes).await.unwrap();
    mutation.publish_unrooted(vec![staged]).await.unwrap();
    source.remove(&oid);
    source.remove(&blob);
    assert!(
        repository
            .import(source.request(vec![root.clone()]))
            .await
            .is_err()
    );
    assert_eq!(
        repository
            .metadata()
            .snapshot()
            .await
            .unwrap()
            .validated_closures(std::slice::from_ref(&root))
            .await
            .unwrap(),
        [false]
    );
    assert_eq!(source.blob(b"missing child"), blob);
    let repaired = repository
        .import(source.request(vec![root.clone()]))
        .await
        .unwrap();
    assert_eq!(repaired.report.imported_objects, 1);
    assert!(matches!(
        repository.verify_closure(&root).await.unwrap(),
        ClosureStatus::Complete { objects: 2 }
    ));
}

#[tokio::test]
async fn supports_sha256_and_rejects_wrong_types() {
    let source = Source::new("sha256");
    let blob = source.blob(b"sha256 data");
    let root = key(
        GitObjectFormat::Sha256,
        GitObjectKind::Tree,
        &source.tree(&format!("100644 blob {blob}\tfile\n")),
    );
    let repository = Repository::<MemoryBlobStore, MemoryMetadataStore>::memory().unwrap();
    let imported = repository
        .import(source.request(vec![root.clone()]))
        .await
        .unwrap();
    assert_eq!(imported.report.imported_objects, 2);
    assert!(matches!(
        repository.verify_closure(&root).await.unwrap(),
        ClosureStatus::Complete { objects: 2 }
    ));
    let wrong = key(GitObjectFormat::Sha256, GitObjectKind::Tree, &blob);
    match repository.import(source.request(vec![wrong.clone()])).await {
        Err(GitClosureImportError::RootKind { root, actual }) => {
            assert_eq!(root, wrong);
            assert_eq!(actual, GitObjectKind::Blob);
        }
        other => panic!("expected a selected-root type error, got {other:?}"),
    }
    // A caller's wrong selection is permanent input, not a retryable backend fault.
    let application = casita::Repository::memory().unwrap();
    let error = application
        .import(source.request(vec![wrong]))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), casita::ErrorKind::InvalidInput);
    assert_eq!(error.retry_disposition(), casita::RetryDisposition::Never);
}

#[tokio::test]
async fn malformed_root_selections_are_invalid_input() {
    let source = Source::new("sha1");
    let selected = key(
        GitObjectFormat::Sha1,
        GitObjectKind::Blob,
        &source.blob(b"x"),
    );
    let namespaced = |namespace: &str| {
        ObjectKey::new(namespace.parse().unwrap(), selected.native_id().to_vec()).unwrap()
    };
    let sha256 = key(
        GitObjectFormat::Sha256,
        GitObjectKind::Blob,
        &"ab".repeat(32),
    );
    for selection in [
        // Not a native Git namespace.
        vec![namespaced("example.opaque.v1")],
        // A SHA-1 object ID under a SHA-256 namespace.
        vec![namespaced(casita::experimental::GIT_SHA256_BLOB_NAMESPACE)],
        vec![selected.clone(), sha256],
    ] {
        let repository = Repository::<MemoryBlobStore, MemoryMetadataStore>::memory().unwrap();
        match repository.import(source.request(selection.clone())).await {
            Err(GitClosureImportError::InvalidSelection(_)) => {}
            other => panic!("expected an invalid selection for {selection:?}, got {other:?}"),
        }
        let application = casita::Repository::memory().unwrap();
        let error = application
            .import(source.request(selection))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), casita::ErrorKind::InvalidInput, "{error}");
        assert_eq!(error.retry_disposition(), casita::RetryDisposition::Never);
    }
}

#[tokio::test]
async fn a_linked_object_with_a_different_source_type_is_invalid_data() {
    let source = Source::new("sha1");
    let blob = source.blob(b"linked contents");
    let subtree = source.tree(&format!("100644 blob {blob}\tfile\n"));
    // `git mktree` rejects this, so write the inconsistent tree literally: its
    // entry links the subtree's OID as a blob.
    let mut body = b"100644 wrong\0".to_vec();
    body.extend(data_encoding::HEXLOWER.decode(subtree.as_bytes()).unwrap());
    let root = tree(&source.git(
        &["hash-object", "-t", "tree", "-w", "--stdin", "--literally"],
        &body,
    ));
    let repository = Repository::<MemoryBlobStore, MemoryMetadataStore>::memory().unwrap();
    match repository.import(source.request(vec![root.clone()])).await {
        Err(GitClosureImportError::Git(error)) => {
            assert!(
                error
                    .to_string()
                    .contains("linked as a blob but stored as a tree"),
                "{error}"
            );
        }
        other => panic!("expected invalid source data, got {other:?}"),
    }
    let snapshot = repository.metadata().snapshot().await.unwrap();
    assert_eq!(
        snapshot
            .validated_closures(std::slice::from_ref(&root))
            .await
            .unwrap(),
        [false]
    );
    let application = casita::Repository::memory().unwrap();
    let error = application
        .import(source.request(vec![root]))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), casita::ErrorKind::InvalidData);
}

#[tokio::test]
async fn closure_witnesses_survive_reopening_a_local_repository() {
    let source = Source::new("sha1");
    let blob = source.blob(b"persistent contents");
    let root = tree(&source.tree(&format!("100644 blob {blob}\tfile\n")));
    let destination = tempfile::tempdir().unwrap();
    {
        let repository = Repository::local(destination.path()).await.unwrap();
        let imported = repository
            .import(source.request(vec![root.clone()]))
            .await
            .unwrap();
        let session = repository.mutation_session().await.unwrap();
        session
            .publish_rooted(Vec::new(), "selected".try_into().unwrap(), root.clone())
            .await
            .unwrap();
        drop(imported);
        drop(session);
        repository.flush().await.unwrap();
    }
    casita::experimental::flush_repository_leases()
        .await
        .unwrap();
    let repository = Repository::local(destination.path()).await.unwrap();
    let imported = repository
        .import(GitClosureImport::new(
            source.0.path().join("missing"),
            [root],
        ))
        .await
        .unwrap();
    assert_eq!(imported.report.imported_objects, 0);
    assert_eq!(imported.report.reused_objects, 1);
    assert_eq!(imported.report.source_bytes, 0);
}

/// Importing into a mutation session leaves that session retaining the
/// closure: collection keeps it until the session names it in a root.
#[tokio::test]
async fn a_session_import_retains_its_closure_for_the_session() {
    use casita::import::Importer;
    let source = Source::new("sha1");
    let blob = source.blob(b"session contents");
    let root = tree(&source.tree(&format!("100644 blob {blob}\tfile\n")));
    let repository = Repository::<MemoryBlobStore, MemoryMetadataStore>::memory().unwrap();
    let session = repository.mutation_session().await.unwrap();
    let report = source
        .request(vec![root.clone()])
        .import(&session)
        .await
        .unwrap();
    assert_eq!(report.imported_objects, 2);

    // Garbage born after the import, so the collection runs against a state
    // in which only the session protects the imported closure.
    let other = repository.mutation_session().await.unwrap();
    let garbage = other.stage_blob(b"unretained").await.unwrap();
    other.publish_unrooted(vec![garbage]).await.unwrap();
    drop(other);
    casita::experimental::flush_repository_leases()
        .await
        .unwrap();
    let collected = repository.collect().await.unwrap();
    assert_eq!(collected.removed.logical_objects, 1);

    session
        .publish_rooted(Vec::new(), "imported".try_into().unwrap(), root.clone())
        .await
        .unwrap();
    drop(session);
    casita::experimental::flush_repository_leases()
        .await
        .unwrap();
    assert_eq!(
        repository.collect().await.unwrap().removed.logical_objects,
        0
    );
    assert_eq!(
        repository.verify_closure(&root).await.unwrap(),
        ClosureStatus::Complete { objects: 2 }
    );
}

/// A present built-in Git blob is its own completeness proof. Imports record
/// no witness for it unless it was selected, and still stop there later.
#[tokio::test]
async fn git_blobs_derive_completeness_without_witness_rows() {
    let source = Source::new("sha1");
    let leaf_oid = source.blob(b"leaf contents");
    let selected = source.blob(b"selected contents");
    let root = tree(&source.tree(&format!("100644 blob {leaf_oid}\tfile\n")));
    let leaf = key(GitObjectFormat::Sha1, GitObjectKind::Blob, &leaf_oid);
    let selected = key(GitObjectFormat::Sha1, GitObjectKind::Blob, &selected);
    let repository = Repository::<MemoryBlobStore, MemoryMetadataStore>::memory().unwrap();
    let imported = repository
        .import(source.request(vec![root.clone(), selected.clone()]))
        .await
        .unwrap();
    assert_eq!(imported.report.imported_objects, 3);
    // Selected roots keep the stored witness fast root changes require.
    let witnesses = |keys: Vec<ObjectKey>| {
        let repository = &repository;
        async move {
            repository
                .metadata()
                .snapshot()
                .await
                .unwrap()
                .validated_closures(&keys)
                .await
                .unwrap()
        }
    };
    assert_eq!(
        witnesses(vec![root.clone(), leaf.clone(), selected.clone()]).await,
        [true, false, true]
    );
    assert_eq!(
        repository.verify_closure(&root).await.unwrap(),
        ClosureStatus::Complete { objects: 2 }
    );

    let warm = repository
        .import(GitClosureImport::new(
            source.0.path().join("nonexistent"),
            [root.clone(), selected.clone()],
        ))
        .await
        .unwrap();
    assert_eq!(warm.report.imported_objects, 0);
    assert_eq!(warm.report.reused_objects, 2);
    assert_eq!(warm.report.source_bytes, 0);

    // A new tree over the unwitnessed blob reuses it on presence alone.
    let added = source.blob(b"added contents");
    let changed = tree(&source.tree(&format!(
        "100644 blob {leaf_oid}\tfile\n100644 blob {added}\tnew\n"
    )));
    let delta = repository
        .import(source.request(vec![changed.clone()]))
        .await
        .unwrap();
    assert_eq!(delta.report.imported_objects, 2);
    assert_eq!(delta.report.reused_objects, 1);
    assert_eq!(
        witnesses(vec![
            changed.clone(),
            key(GitObjectFormat::Sha1, GitObjectKind::Blob, &added)
        ])
        .await,
        [true, false]
    );
    assert_eq!(
        repository.verify_closure(&changed).await.unwrap(),
        ClosureStatus::Complete { objects: 3 }
    );
}

#[path = "support/counting_blob_store.rs"]
mod counting_blob_store;

/// Publishing a new tree over present Git blobs reads only the tree: the
/// incremental check settles each unwitnessed blob from its record.
#[tokio::test]
async fn incremental_checks_settle_git_blobs_without_reading_them() {
    use std::sync::atomic::Ordering;
    const FILES: usize = 8;
    let source = Source::new("sha1");
    let mut entries = String::new();
    for index in 0..FILES {
        let blob = source.blob(format!("file {index}").as_bytes());
        entries.push_str(&format!("100644 blob {blob}\tfile{index}\n"));
    }
    let first = tree(&source.tree(&entries));
    let payloads = counting_blob_store::CountingBlobStore::new();
    let reads = payloads.reads.clone();
    let repository = Repository::new(payloads, MemoryMetadataStore::new().unwrap());
    let imported = repository
        .import(source.request(vec![first]))
        .await
        .unwrap();
    let oid = source.tree(&format!(
        "{entries}120000 blob {}\tlink\n",
        source.blob(b"file0")
    ));
    let body = Command::new("git")
        .arg("-C")
        .arg(source.0.path())
        .args(["cat-file", "tree", &oid])
        .output()
        .unwrap()
        .stdout;
    let session = repository.mutation_session().await.unwrap();
    let link = source.blob(b"file0");
    let link = session
        .stage_object(
            key(GitObjectFormat::Sha1, GitObjectKind::Blob, &link),
            b"file0",
        )
        .await
        .unwrap();
    let staged = session.stage_object(tree(&oid), &body).await.unwrap();
    reads.store(0, Ordering::SeqCst);
    session
        .publish_rooted(
            vec![link, staged],
            "changed".try_into().unwrap(),
            tree(&oid),
        )
        .await
        .unwrap();
    // Only the tree is opened. Stored and newly staged blobs alike are
    // settled from their records.
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    assert_eq!(
        repository.verify_closure(&tree(&oid)).await.unwrap(),
        ClosureStatus::Complete { objects: FILES + 2 }
    );
    drop(imported);
}

/// Bytes this process passed to write calls, including the repository's
/// payload, metadata and pin ledger writes. Linux only.
fn process_written_bytes() -> Option<u64> {
    let io = std::fs::read_to_string("/proc/self/io").ok()?;
    io.lines()
        .find_map(|line| line.strip_prefix("wchar:"))?
        .trim()
        .parse()
        .ok()
}

/// Reset the process's peak resident set to its current one, so the next
/// reading covers only what follows. Linux 4.0 and later.
fn reset_peak_rss() -> bool {
    std::fs::write("/proc/self/clear_refs", "5").is_ok()
}

/// The process's peak resident set since start or the last reset. Linux only.
fn process_peak_rss_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let kib: u64 = status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))?
        .trim()
        .strip_suffix("kB")?
        .trim()
        .parse()
        .ok()?;
    kib.checked_mul(1024)
}

thread_local! {
    static WRITER_ROTATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Writer rotation events the importer has emitted on this thread. Imports
/// polled by a single-threaded test runtime emit them on the test's thread.
///
/// The counter is the process-wide default subscriber. A thread-scoped one is
/// not enough: with a single dispatcher, tracing caches a callsite's interest
/// from whichever thread reaches it first, which may be another test's.
fn writer_rotations() -> usize {
    static INSTALLED: std::sync::Once = std::sync::Once::new();
    INSTALLED.call_once(|| {
        tracing::subscriber::set_global_default(tracing_subscriber::layer::SubscriberExt::with(
            tracing_subscriber::Registry::default(),
            WriterRotations,
        ))
        .expect("no other global subscriber");
    });
    WRITER_ROTATIONS.with(std::cell::Cell::get)
}

/// Counts the importer's writer rotation events. Every other callsite stays
/// disabled, so measured imports pay nothing for unrelated instrumentation.
struct WriterRotations;

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for WriterRotations {
    fn register_callsite(
        &self,
        metadata: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        if metadata.is_event()
            && metadata.target() == "casita::git::repository::closure_import"
            && metadata.fields().field("rotated_writers").is_some()
        {
            tracing::subscriber::Interest::always()
        } else {
            tracing::subscriber::Interest::never()
        }
    }

    fn on_event(&self, _: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        WRITER_ROTATIONS.with(|count| count.set(count.get() + 1));
    }
}

/// Permanent workload: benchmark run git-closure-import. Correctness audits
/// deliberately run outside the timed region.
#[tokio::test]
#[ignore = "run through benchmark run git-closure-import"]
async fn benchmark_git_closure_import() {
    use casita::experimental::{FormatLimits, SpillLimits};
    let backend = std::env::var("CASITA_GIT_CLOSURE_BACKEND").unwrap_or("memory".into());
    if backend == "local" {
        let destination = tempfile::tempdir().unwrap();
        let repository = Repository::local(destination.path())
            .await
            .unwrap()
            .with_spill_limits(SpillLimits {
                max_memory_objects: 64,
                ..Default::default()
            });
        run_git_closure_benchmark(&repository).await;
        repository.flush().await.unwrap();
    } else {
        assert_eq!(backend, "memory");
        let repository = Repository::with_formats(
            MemoryBlobStore::new(),
            MemoryMetadataStore::new().unwrap(),
            casita::experimental::FormatRegistry::builtin(),
            FormatLimits {
                max_batch_objects: 64,
                ..Default::default()
            },
        )
        .with_spill_limits(SpillLimits {
            max_memory_objects: 64,
            ..Default::default()
        });
        run_git_closure_benchmark(&repository).await;
    }
    casita::experimental::flush_repository_leases()
        .await
        .unwrap();
}

async fn run_git_closure_benchmark<PS: casita::experimental::BlobStore, SS: MetadataStore>(
    repository: &Repository<PS, SS>,
) {
    use gix::objs::Write as _;

    let backend = std::env::var("CASITA_GIT_CLOSURE_BACKEND").unwrap_or("memory".into());
    let file_bytes: usize = std::env::var("CASITA_GIT_CLOSURE_FILE_BYTES")
        .unwrap_or("1024".into())
        .parse()
        .unwrap();
    let concurrency: usize = std::env::var("CASITA_GIT_CLOSURE_CONCURRENCY")
        .unwrap_or("16".into())
        .parse()
        .unwrap();
    let content = std::env::var("CASITA_GIT_CLOSURE_CONTENT").unwrap_or("repeated".into());
    let count: usize = std::env::var("CASITA_GIT_CLOSURE_FILES")
        .unwrap()
        .parse()
        .unwrap();
    let budget: u64 = std::env::var("CASITA_GIT_CLOSURE_BYTES")
        .unwrap()
        .parse()
        .unwrap();
    let packed = std::env::var("CASITA_GIT_CLOSURE_PACKED").unwrap() == "1";
    let source = Source::new("sha1");
    // Write loose objects in-process. Spawning Git once per blob dominates
    // setup for the large rotation cases. Git still assembles the trees
    // and packs the source when requested.
    let objects = gix::odb::at(source.0.path().join("objects"), gix::hash::Kind::Sha1).unwrap();
    let mut entries = String::new();
    // Every blob any operation imports, so stored blob witnesses are counted
    // exactly after each one.
    let mut blobs = Vec::with_capacity(count + 2);
    for i in 0..count {
        let size = if content == "mixed" && i % 16 != 0 {
            1024
        } else {
            file_bytes
        };
        let mut body = vec![b'x'; size];
        if content == "random" || content == "mixed" {
            // Stable incompressible bytes, independent of the importer and its hashes.
            let mut state = (i as u64 + 1).wrapping_mul(0x9e3779b97f4a7c15);
            for part in body.chunks_mut(8) {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                part.copy_from_slice(&state.to_le_bytes()[..part.len()]);
            }
        }
        body[..8].copy_from_slice(&(i as u64).to_le_bytes());
        let blob = objects.write_buf(gix::objs::Kind::Blob, &body).unwrap();
        entries.push_str(&format!("100644 blob {blob}\tfile{i:08}\n"));
        blobs.push(
            git_object_key(
                GitObjectFormat::Sha1,
                GitObjectKind::Blob,
                bytes::Bytes::copy_from_slice(blob.as_bytes()),
            )
            .unwrap(),
        );
    }
    drop(objects);
    let subtree = source.tree(&entries);
    let first = tree(&source.tree(&format!("040000 tree {subtree}\tshared\n")));
    // Keep packing independent of commit history: Git permits tree-valued
    // refs outside refs/heads, and repack includes their reachable objects.
    if packed {
        let (_, _, oid) = casita::experimental::git_key_parts(&first).unwrap();
        source.git(
            &[
                "update-ref",
                "refs/benchmark/base",
                &data_encoding::HEXLOWER.encode(oid),
            ],
            b"",
        );
        source.git(&["repack", "-adf", "--window=16"], b"");
    }
    let mut holds = Vec::new();
    for operation in ["cold", "warm", "subtree-delta", "wide-delta"] {
        let root = match operation {
            "cold" | "warm" => first.clone(),
            "subtree-delta" => {
                let blob = source.blob(b"new leaf");
                blobs.push(key(GitObjectFormat::Sha1, GitObjectKind::Blob, &blob));
                tree(&source.tree(&format!(
                    "040000 tree {subtree}\trenamed\n100644 blob {blob}\tnew\n"
                )))
            }
            "wide-delta" => {
                let blob = source.blob(b"wide new leaf");
                blobs.push(key(GitObjectFormat::Sha1, GitObjectKind::Blob, &blob));
                tree(&source.tree(&format!("{entries}100644 blob {blob}\tnew\n")))
            }
            _ => unreachable!(),
        };
        let request = source
            .request(vec![root.clone()])
            .with_max_buffered_bytes(budget.try_into().unwrap())
            .with_concurrency(concurrency.try_into().unwrap());
        let rotated = writer_rotations();
        // GNU time reads the same high-water mark at exit. Preserve every
        // interval (including setup and audits) before clearing it. If the
        // mark is unavailable, leave the process-wide measurement intact.
        let prior_peak_rss_bytes = process_peak_rss_bytes();
        let peak_reset = prior_peak_rss_bytes.is_some() && reset_peak_rss();
        let written = process_written_bytes();
        let start = std::time::Instant::now();
        let imported = repository.import(request).await.unwrap();
        let nanos = start.elapsed().as_nanos();
        // Sampled before the audits below, which are not part of the import.
        // Without a reset, the peak could belong to an earlier operation.
        let peak_rss_bytes = peak_reset.then(process_peak_rss_bytes).flatten();
        let rotations = writer_rotations() - rotated;
        let written_bytes = process_written_bytes()
            .zip(written)
            .and_then(|(after, before)| after.checked_sub(before));
        let (new, reused, reachable) = match operation {
            "cold" => (count + 2, 0, count + 2),
            "warm" => (0, 1, count + 2),
            "subtree-delta" => (2, 1, count + 3),
            "wide-delta" => (2, count, count + 2),
            _ => unreachable!(),
        };
        assert_eq!(imported.report.imported_objects, new);
        assert_eq!(imported.report.reused_objects, reused);
        assert_eq!(
            repository.verify_closure(&root).await.unwrap(),
            ClosureStatus::Complete { objects: reachable }
        );
        // Blobs are witnessed exactly as the declared policy says, while the
        // selected tree always keeps its own witness.
        let snapshot = repository.metadata().snapshot().await.unwrap();
        let blob_witnesses = snapshot
            .validated_closures(&blobs)
            .await
            .unwrap()
            .into_iter()
            .filter(|witnessed| *witnessed)
            .count();
        let stored_blobs = match WITNESS_POLICY {
            "stored-blobs" => blobs.len(),
            "derived-blobs" => 0,
            policy => panic!("unknown witness policy {policy}"),
        };
        assert_eq!(blob_witnesses, stored_blobs);
        assert_eq!(
            snapshot
                .validated_closures(std::slice::from_ref(&root))
                .await
                .unwrap(),
            [true]
        );
        println!(
            "git_closure_sample {}",
            serde_json::json!({
                "operation": operation, "files": count, "packed": packed,
                "backend": backend, "file_bytes": file_bytes, "content": content,
                "concurrency": concurrency, "publication_batch_objects": repository.limits().max_batch_objects,
                "max_buffered_bytes": budget, "wall_nanos": nanos,
                "written_bytes": written_bytes, "peak_rss_bytes": peak_rss_bytes,
                "prior_peak_rss_bytes": prior_peak_rss_bytes,
                "writer_rotations": rotations,
                "imported_objects": imported.report.imported_objects,
                "reused_objects": imported.report.reused_objects,
                "source_bytes": imported.report.source_bytes,
                "root": root.to_string(), "witness_policy": WITNESS_POLICY,
                "blob_witnesses": blob_witnesses,
                "correctness": "exact imported/reused counts and exhaustive closure verification"
            })
        );
        holds.push(imported);
    }
}

#[tokio::test]
async fn packed_alternates_import_tag_and_commit_closures_without_following_gitlinks() {
    let source = Source::new("sha1");
    let blob = source.blob(b"packed alternate content");
    let gitlink = "1111111111111111111111111111111111111111";
    let tree_oid = source.tree(&format!(
        "100644 blob {blob}\tfile\n160000 commit {gitlink}\tsubmodule\n"
    ));
    let commit = source.git(
        &[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.com",
            "commit-tree",
            &tree_oid,
        ],
        b"commit\n",
    );
    let tag = source.git(&["mktag"], format!("object {commit}\ntype commit\ntag v1\ntagger Test <test@example.com> 1 +0000\n\nrelease\n").as_bytes());
    source.git(&["update-ref", "refs/tags/v1", &tag], b"");
    source.git(&["repack", "-adf", "--window=16"], b"");
    let alternate = Source::new("sha1");
    std::fs::write(
        alternate.0.path().join("objects/info/alternates"),
        format!("{}\n", source.0.path().join("objects").display()),
    )
    .unwrap();
    let repository = Repository::<MemoryBlobStore, MemoryMetadataStore>::memory().unwrap();
    let root = key(GitObjectFormat::Sha1, GitObjectKind::Tag, &tag);
    let imported = repository
        .import(alternate.request(vec![root.clone()]))
        .await
        .unwrap();
    assert_eq!(imported.report.imported_objects, 4);
    assert_eq!(
        repository.verify_closure(&root).await.unwrap(),
        ClosureStatus::Complete { objects: 4 }
    );
    assert!(
        imported
            .reader
            .object(&key(GitObjectFormat::Sha1, GitObjectKind::Commit, gitlink))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn failed_import_checkpoints_never_claim_an_incomplete_tree_is_validated() {
    use casita::experimental::{FormatLimits, FormatRegistry};
    let source = Source::new("sha1");
    let blob = source.blob(b"temporarily missing");
    let tree_oid = source.tree(&format!("100644 blob {blob}\tfile\n"));
    let root = tree(&tree_oid);
    source.remove(&blob);
    let repository = Repository::with_formats(
        MemoryBlobStore::new(),
        MemoryMetadataStore::new().unwrap(),
        FormatRegistry::builtin(),
        FormatLimits {
            max_batch_objects: 1,
            ..Default::default()
        },
    );
    assert!(
        repository
            .import(source.request(vec![root.clone()]))
            .await
            .is_err()
    );
    let hold = repository.owned_retention_hold().await.unwrap();
    assert!(
        hold.object(&root).await.unwrap().is_some(),
        "the parent was checkpointed before its missing child was discovered"
    );
    assert_eq!(
        hold.snapshot()
            .validated_closures(std::slice::from_ref(&root))
            .await
            .unwrap(),
        [false]
    );
    assert_eq!(source.blob(b"temporarily missing"), blob);
    source.remove(&tree_oid);
    let resumed = repository
        .import(source.request(vec![root.clone()]))
        .await
        .unwrap();
    assert_eq!(resumed.report.imported_objects, 1);
    assert_eq!(
        repository.verify_closure(&root).await.unwrap(),
        ClosureStatus::Complete { objects: 2 }
    );
}

#[tokio::test]
async fn cancelled_closure_imports_do_not_publish_completeness_and_can_resume() {
    use casita::experimental::{FormatLimits, FormatRegistry};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // Single-object batches publish each record as soon as it is staged, so a
    // cancellation can follow a published parent.
    let repository = || {
        Repository::with_formats(
            MemoryBlobStore::new(),
            MemoryMetadataStore::new().unwrap(),
            FormatRegistry::builtin(),
            FormatLimits {
                max_batch_objects: 1,
                ..Default::default()
            },
        )
    };
    // The last child is in a second discovery frontier only for 257 children.
    for count in [255usize, 256, 257] {
        let source = Source::new("sha1");
        let mut entries = String::new();
        for index in 0..count {
            let blob = source.blob(&(index as u64).to_le_bytes());
            entries.push_str(&format!("100644 blob {blob}\tf{index:04}\n"));
        }
        let root = tree(&source.tree(&entries));
        let checks = Arc::new(AtomicUsize::new(0));
        let observed = checks.clone();
        repository()
            .import(
                source
                    .request(vec![root.clone()])
                    .with_cancellation_check(move || {
                        observed.fetch_add(1, Ordering::SeqCst);
                        false
                    }),
            )
            .await
            .unwrap();
        let total = checks.load(Ordering::SeqCst);
        // Cancel before opening the source, while decoding the root, after
        // publishing it and two children, before publishing the last child,
        // before proving closures, and between proving and marking them.
        for (cancel_after, published) in [
            (0, 0),
            (4, 0),
            (16, 3),
            (total - 4, count),
            (total - 2, count + 1),
            (total - 1, count + 1),
        ] {
            let repository = repository();
            let checks = Arc::new(AtomicUsize::new(0));
            let observed = checks.clone();
            let request = if cancel_after == 0 {
                // Pre-cancellation must be observable before opening a source.
                GitClosureImport::new(source.0.path().join("absent"), [root.clone()])
            } else {
                source.request(vec![root.clone()])
            };
            let result = repository
                .import(request.with_cancellation_check(move || {
                    observed.fetch_add(1, Ordering::SeqCst) >= cancel_after
                }))
                .await;
            assert!(
                matches!(result, Err(GitClosureImportError::Cancelled)),
                "{result:?}"
            );
            assert_eq!(checks.load(Ordering::SeqCst), cancel_after + 1);
            let hold = repository.owned_retention_hold().await.unwrap();
            assert_eq!(
                hold.snapshot()
                    .validated_closures(std::slice::from_ref(&root))
                    .await
                    .unwrap(),
                [false],
                "an interrupted traversal must not leave a reusable completeness mark",
            );
            let resumed = repository
                .import(source.request(vec![root.clone()]))
                .await
                .unwrap();
            assert_eq!(
                resumed.report.imported_objects,
                count + 1 - published,
                "cancelled after {cancel_after} of {total} checks"
            );
            assert_eq!(
                repository.verify_closure(&root).await.unwrap(),
                ClosureStatus::Complete { objects: count + 1 }
            );
            repository
                .mutation_session()
                .await
                .unwrap()
                .publish_rooted(Vec::new(), "resumed".try_into().unwrap(), root.clone())
                .await
                .unwrap();
            assert!(repository.fsck().await.unwrap().is_clean());
        }
    }
}

#[tokio::test]
async fn cancelling_inside_a_decode_batch_leaves_only_collectible_residue() {
    use casita::experimental::{FormatLimits, FormatRegistry};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // Default limits stage every child for one publication batch, so a
    // cancellation in the decode worker leaves staged payloads unpublished.
    let repository = || {
        Repository::with_formats(
            MemoryBlobStore::new(),
            MemoryMetadataStore::new().unwrap(),
            FormatRegistry::builtin(),
            FormatLimits::default(),
        )
    };
    let count = 300;
    let source = Source::new("sha1");
    let mut entries = String::new();
    for index in 0..count {
        let blob = source.blob(&(index as u64).to_le_bytes());
        entries.push_str(&format!("100644 blob {blob}\tf{index:04}\n"));
    }
    let root = tree(&source.tree(&entries));
    let import = |repository: &Repository<_, _>, cancel_after: usize| {
        let checks = Arc::new(AtomicUsize::new(0));
        let observed = checks.clone();
        let request = source
            .request(vec![root.clone()])
            .with_cancellation_check(move || {
                observed.fetch_add(1, Ordering::SeqCst) >= cancel_after
            });
        let repository = repository.clone();
        async move {
            (
                repository.import(request).await,
                checks.load(Ordering::SeqCst),
            )
        }
    };
    let (complete, total) = import(&repository(), usize::MAX).await;
    complete.unwrap();

    // The decode worker checks between objects, so most checks fall inside
    // the batch and the midpoint cancels while children are still decoding.
    assert!(total > count && total < 2 * count, "{total} checks");
    let cancelled = repository();
    let (result, checks) = import(&cancelled, total / 2).await;
    assert!(
        matches!(result, Err(GitClosureImportError::Cancelled)),
        "{result:?}"
    );
    assert_eq!(checks, total / 2 + 1);
    // The session and its staging pins are released, so collection removes
    // the staged residue and the repository stays healthy.
    assert!(cancelled.collect().await.unwrap().removed.payload_blobs > 0);
    assert!(cancelled.fsck().await.unwrap().is_clean());
    let resumed = cancelled
        .import(source.request(vec![root.clone()]))
        .await
        .unwrap();
    assert_eq!(resumed.report.imported_objects, count + 1);
    assert_eq!(
        cancelled.verify_closure(&root).await.unwrap(),
        ClosureStatus::Complete { objects: count + 1 }
    );
}

#[test]
fn cancellable_requests_remain_unwind_safe() {
    fn unwind_safe<T: std::panic::UnwindSafe + std::panic::RefUnwindSafe>(_: &T) {}
    let cancelled = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    unwind_safe(
        &GitClosureImport::new("objects", [])
            .with_cancellation_check(move || cancelled.load(std::sync::atomic::Ordering::Relaxed)),
    );
}

#[tokio::test]
async fn application_import_reports_cancellation_without_retrying() {
    let repository = casita::Repository::memory().unwrap();
    let error = repository
        .import(GitClosureImport::new("not-opened", []).with_cancellation_check(|| true))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), casita::ErrorKind::Cancelled);
    assert_eq!(error.retry_disposition(), casita::RetryDisposition::Never);
}

#[path = "git_closure_import/rotation.rs"]
mod rotation;
