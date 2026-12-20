//! Exercise link-driven publications through the same importer as ordinary
//! object batches. Shared, already stored leaves isolate the tree publications.
use super::*;
use crate::git::git_object_key_for_body;
use crate::metadata::flush_repository_leases;
use crate::repository::{ClosureStatus, Repository};
use crate::{MemoryBlobStore, MemoryMetadataStore};
use futures::FutureExt;
use std::io::Write;
use std::process::{Command, Stdio};
use std::time::Instant;

#[test]
fn mixed_link_and_object_limits_share_one_rotation_budget() {
    let mut policy = PublicationPolicy::new(3, super::super::MAX_GIT_IMPORT_BATCH_LINKS);
    for index in 0..8 {
        assert!(!policy.rotation_due());
        if index % 2 == 0 {
            assert!(!policy.record_object(1, 999_999));
            assert!(policy.record_object(2, 1 + index / 2));
        } else {
            assert!(!policy.record_object(1, 1));
            assert!(!policy.record_object(2, 1));
            assert!(policy.record_object(3, 1));
        }
        policy.published();
    }
    assert!(policy.rotation_due());
    policy.rotated();
    assert!(!policy.rotation_due());
}

struct Trees {
    directory: tempfile::TempDir,
    repository: Repository<MemoryBlobStore, MemoryMetadataStore>,
    request: GitClosureImport,
}

impl Trees {
    async fn new(count: usize, width: usize) -> Self {
        let repository = Repository::memory().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let git = || {
            let mut command = Command::new("git");
            command
                .current_dir(directory.path())
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null");
            command
        };
        assert!(
            git()
                .args(["init", "--bare", "-q", "--object-format=sha1"])
                .status()
                .unwrap()
                .success()
        );
        let format = GitObjectFormat::Sha1;
        let seed = repository.mutation_session().await.unwrap();
        let mut staged = Vec::new();
        let mut entries = Vec::new();
        for index in 0..width {
            let body = (index as u64).to_le_bytes();
            let key = git_object_key_for_body(format, GitObjectKind::Blob, &body).unwrap();
            write!(entries, "100644 leaf{index:08}\0").unwrap();
            entries.extend_from_slice(git_key_parts(&key).unwrap().2);
            staged.push(seed.stage_object(key, &body).await.unwrap());
            if staged.len() == repository.limits().max_batch_objects {
                seed.publish_unrooted(std::mem::take(&mut staged))
                    .await
                    .unwrap();
            }
        }
        if !staged.is_empty() {
            seed.publish_unrooted(staged).await.unwrap();
        }
        drop(seed);
        flush_repository_leases().await.unwrap();

        let mut roots = Vec::new();
        for index in 0..count {
            // Give the first entry a distinct name that sorts before "leaf".
            entries[b"100644 ".len()] = b'a' + u8::try_from(index).unwrap();
            let mut child = git()
                .args(["hash-object", "-w", "-t", "tree", "--stdin"])
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .spawn()
                .unwrap();
            child.stdin.take().unwrap().write_all(&entries).unwrap();
            assert!(child.wait().unwrap().success());
            roots.push(git_object_key_for_body(format, GitObjectKind::Tree, &entries).unwrap());
        }
        let request = GitClosureImport::new(directory.path().join("objects"), roots)
            .with_concurrency(1.try_into().unwrap());
        Self {
            directory,
            repository,
            request,
        }
    }
}

async fn link_sample(trees: usize, width: usize, limit: usize) -> (u128, usize) {
    let Trees {
        directory: _directory,
        repository,
        request,
    } = Trees::new(trees, width).await;
    let start = Instant::now();
    let mut writer = ImportWriter::owned(repository.mutation_session().await.unwrap());
    let report = import_with_link_limit(&mut writer, &request, limit)
        .await
        .unwrap();
    let reader = repository.owned_read_hold().await.unwrap();
    let ImportWriter::Owned(owned) = writer else {
        unreachable!()
    };
    let rotations = owned.rotations;
    drop(owned);
    let nanos = start.elapsed().as_nanos();
    assert_eq!(report.imported_objects, trees);
    assert_eq!(report.reused_objects, width);
    assert_eq!(rotations, usize::from(width >= limit && trees > 8));
    flush_repository_leases().await.unwrap();
    repository.collect().await.unwrap();
    assert_eq!(
        reader
            .snapshot()
            .validated_closures(&request.roots)
            .await
            .unwrap(),
        vec![true; trees]
    );
    for root in &request.roots {
        assert_eq!(
            repository.verify_closure(root).await.unwrap(),
            ClosureStatus::Complete { objects: width + 1 }
        );
    }
    (nanos, rotations)
}

#[tokio::test]
async fn links_trigger_rotation_only_when_another_group_arrives() {
    for width in [3, 4, 5] {
        for trees in [7, 8, 9] {
            link_sample(trees, width, 4).await;
        }
    }
}

#[tokio::test]
async fn cancellation_after_link_rotation_keeps_both_writers_outputs_until_release() {
    let Trees {
        directory: _directory,
        repository,
        request,
    } = Trees::new(10, 4).await;
    let state = repository.metadata().clone();
    let generation = state.snapshot().await.unwrap().generation().unwrap();
    // Memory snapshots are synchronous. Stop after the new writer publishes
    // its first tree, independently of how many callback polls preceded it.
    let request = request.with_cancellation_check(move || {
        state
            .snapshot()
            .now_or_never()
            .unwrap()
            .unwrap()
            .generation()
            .unwrap()
            >= generation + 9
    });
    let mut writer = ImportWriter::owned(repository.mutation_session().await.unwrap());
    assert!(matches!(
        import_with_link_limit(&mut writer, &request, 4).await,
        Err(GitClosureImportError::Cancelled)
    ));
    let ImportWriter::Owned(owned) = &writer else {
        unreachable!()
    };
    assert_eq!(owned.rotations, 1);
    flush_repository_leases().await.unwrap();
    repository.collect().await.unwrap();
    let snapshot = repository.metadata().snapshot().await.unwrap();
    let records = snapshot.object_batch(&request.roots).await.unwrap();
    assert_eq!(records.iter().flatten().count(), 9);
    assert_eq!(
        snapshot.validated_closures(&request.roots).await.unwrap(),
        [false; 10]
    );
    drop(snapshot);
    drop(writer);
    flush_repository_leases().await.unwrap();
    repository.collect().await.unwrap();
    let snapshot = repository.metadata().snapshot().await.unwrap();
    assert!(
        snapshot
            .object_batch(&request.roots)
            .await
            .unwrap()
            .iter()
            .all(Option::is_none)
    );
}

#[tokio::test]
#[ignore = "run through benchmark run git-closure-import-links"]
async fn benchmark_link_rotation() {
    let limit: usize = std::env::var("CASITA_GIT_LINK_LIMIT")
        .unwrap()
        .parse()
        .unwrap();
    assert!(matches!(limit, 64 | 4096));
    for width in [limit - 1, limit, limit + 1] {
        for trees in [7, 8, 9] {
            let (nanos, rotations) = link_sample(trees, width, limit).await;
            println!(
                "git_link_sample {}",
                serde_json::json!({
                    "trees": trees, "links_per_tree": width, "link_limit": limit,
                    "writer_rotations": rotations, "nanos": nanos,
                })
            );
        }
    }
}
