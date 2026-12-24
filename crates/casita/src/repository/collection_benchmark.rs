//! Local collection probes for `benchmark run deletion-ordering` and
//! `benchmark run root-eviction`.

use super::*;
use std::collections::BTreeSet;
use std::time::Instant;

/// Time the full pressure loop on a local cache. Include the first growth
/// step, the 256-root cap, a full capped batch and the scan page boundary.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "performance probe; run through benchmark run root-eviction"]
async fn benchmark_root_eviction() {
    let iterations: usize = std::env::var("CASITA_ROOT_EVICTION_BENCH_ITERATIONS")
        .unwrap_or_else(|_| "1".into())
        .parse()
        .unwrap();
    assert!(iterations > 0);
    // A pressure pass over a permanent-only repository should only have
    // to check the empty policy namespace, regardless of its root count.
    let mut permanent_elapsed = 0;
    for _ in 0..iterations {
        let directory = tempfile::tempdir().unwrap();
        let repo = Repository::local(directory.path()).await.unwrap();
        let session = repo.mutation_session().await.unwrap();
        let object = session.stage_blob(b"release").await.unwrap();
        let target = object.record().key().clone();
        session.publish_unrooted(vec![object]).await.unwrap();
        for start in (0..4096).step_by(1024) {
            let changes = (start..start + 1024)
                .map(|i| RootChange::Set {
                    name: format!("release/{i:05}").parse().unwrap(),
                    target: target.clone(),
                })
                .collect();
            session.publish(vec![], changes).await.unwrap();
        }
        drop(session);
        repo.flush().await.unwrap();
        let started = Instant::now();
        let released = repo
            .evict_roots_until(|| std::future::ready(crate::DiskUsage::new(100, 25)))
            .await
            .unwrap();
        permanent_elapsed += started.elapsed().as_nanos();
        assert_eq!(released, 0);
        let snapshot = repo.metadata().snapshot().await.unwrap();
        assert_eq!(
            snapshot
                .roots()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .len(),
            4096
        );
    }
    println!(
        "eviction_permanent_4096_nanos {}",
        permanent_elapsed / iterations as u128
    );

    for (count, expected_passes) in [
        (1usize, 1usize),
        (2, 2),
        (255, 8),
        (256, 9),
        (511, 9),
        (512, 10),
        (1022, 11),
        (1023, 11),
        (1024, 12),
        (1025, 12),
        (4096, 24),
    ] {
        let mut elapsed = 0;
        let mut vacuums = 0;
        let mut publication = 0;
        for _ in 0..iterations {
            let directory = tempfile::tempdir().unwrap();
            let repo = Repository::local(directory.path()).await.unwrap();
            let session = repo.mutation_session().await.unwrap();
            let permanent: RootName = "release".parse().unwrap();
            let mut keep = None;
            for start in (0..count).step_by(1024) {
                let mut objects = Vec::new();
                let mut batch = RootBatch::new();
                // Sixteen build names share each artifact. The first artifact
                // is also referenced by a permanent release.
                for i in start..count.min(start + 1024) {
                    if i % 16 == 0 {
                        objects.push(
                            session
                                .stage_blob(format!("output {i}").as_bytes())
                                .await
                                .unwrap(),
                        );
                    }
                    let target = objects.last().unwrap().record().key().clone();
                    keep.get_or_insert_with(|| target.clone());
                    batch.set_with_retention(
                        format!("cache/{i:05}").parse().unwrap(),
                        target,
                        RootRetention::Evictable,
                    );
                }
                let started = Instant::now();
                let result = session.publish_root_batch(objects, batch).await.unwrap();
                publication += started.elapsed().as_nanos();
                assert!(matches!(result, ConditionalPublishResult::Committed(_)));
            }
            let keep = keep.unwrap();
            session
                .publish_rooted(vec![], permanent.clone(), keep.clone())
                .await
                .unwrap();
            drop(session);
            repo.flush().await.unwrap();

            let mut probes = 0usize;
            let started = Instant::now();
            let released = repo
                .evict_roots_until(|| {
                    probes += 1;
                    std::future::ready(crate::DiskUsage::new(100, 25))
                })
                .await
                .unwrap();
            elapsed += started.elapsed().as_nanos();
            assert_eq!(released, count);
            assert_eq!(probes - 1, expected_passes);
            vacuums += probes - 1;
            drop(repo);
            let reopened = Repository::local(directory.path()).await.unwrap();
            let snapshot = reopened.metadata().snapshot().await.unwrap();
            assert_eq!(
                snapshot
                    .roots()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap()
                    .len(),
                1
            );
            assert_eq!(snapshot.root(&permanent).await.unwrap(), Some(keep));
            assert_eq!(
                snapshot
                    .objects()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap()
                    .len(),
                1
            );
            let prefix =
                crate::MetadataKey::new(root_policy::POLICY_NAMESPACE.parse().unwrap(), "");
            assert!(snapshot.scan(&prefix, None, 1).await.unwrap().is_empty());
            drop(snapshot);
            assert!(reopened.fsck().await.unwrap().is_clean());
            // Drain the fsck reader before its temporary repository disappears.
            crate::flush_repository_leases().await.unwrap();
        }
        println!("eviction_{count}_nanos {}", elapsed / iterations as u128);
        println!(
            "eviction_{count}_publication_nanos {}",
            publication / iterations as u128
        );
        println!("eviction_{count}_vacuums {}", vacuums / iterations);
    }
    println!("eviction_iterations {iterations}");
}

/// A collection pass flushes before every deletion batch; a pass with nothing
/// to delete pays nothing. Garbage counts span a single payload to many
/// deletion batches, so the probe reports how flush cost grows with garbage.
/// Fixture construction is outside timing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "performance probe; run through benchmark run deletion-ordering"]
async fn benchmark_collection_deletion_ordering() {
    let iterations: usize = std::env::var("CASITA_DELETION_ORDERING_BENCH_ITERATIONS")
        .ok()
        .map(|v| v.parse().unwrap())
        .unwrap_or(3);
    let counts: Vec<usize> = std::env::var("CASITA_DELETION_ORDERING_BENCH_OBJECTS")
        .unwrap_or_else(|_| "1,64,1024".into())
        .split(',')
        .map(|v| v.parse().unwrap())
        .collect();
    assert!(iterations > 0 && !counts.is_empty());
    for &count in &counts {
        let (mut deleting, mut idle) = (0_u128, 0_u128);
        let mut flushes_per_pass = BTreeSet::new();
        for iteration in 0..iterations {
            let directory = tempfile::tempdir().unwrap();
            let repository = Repository::local(directory.path()).await.unwrap();
            let commits = repository.metadata().commit_durability().unwrap();
            let session = repository.mutation_session().await.unwrap();
            let mut objects = Vec::new();
            let mut roots = Vec::new();
            for index in 0..count {
                let bytes = format!("garbage {iteration} {index}\n").repeat(1024);
                let object = session.stage_blob(bytes.as_bytes()).await.unwrap();
                roots.push(RootChange::Set {
                    name: format!("garbage/{index}").parse().unwrap(),
                    target: object.record().key().clone(),
                });
                objects.push(object);
            }
            session.publish(objects, roots).await.unwrap();
            drop(session);
            let removals = (0..count)
                .map(|index| RootChange::Remove {
                    name: format!("garbage/{index}").parse().unwrap(),
                })
                .collect();
            repository
                .mutation_session()
                .await
                .unwrap()
                .publish(Vec::new(), removals)
                .await
                .unwrap();

            let before = commits.flushes();
            let started = Instant::now();
            let outcome = repository.collect().await.unwrap();
            deleting += started.elapsed().as_nanos();
            assert_eq!(outcome.removed.logical_objects, count, "{outcome:?}");
            assert!(outcome.removed.chunks + outcome.removed.payload_blobs >= count);
            let flushed = commits.flushes() - before;
            assert!(flushed > 0, "{count} payloads deleted without a flush");
            flushes_per_pass.insert(flushed);

            let before = commits.flushes();
            let started = Instant::now();
            let outcome = repository.collect().await.unwrap();
            idle += started.elapsed().as_nanos();
            assert_eq!(outcome.removed, Default::default(), "{outcome:?}");
            assert_eq!(
                commits.flushes(),
                before,
                "a pass that deleted nothing flushed"
            );
            let reopened = Repository::local(directory.path()).await.unwrap();
            assert!(reopened.fsck().await.unwrap().is_clean());
        }
        println!(
            "deletion_ordering_objects_{count}_collect_nanos {}",
            deleting / iterations as u128
        );
        println!(
            "deletion_ordering_objects_{count}_idle_collect_nanos {}",
            idle / iterations as u128
        );
        assert_eq!(
            flushes_per_pass.len(),
            1,
            "flush count varied across identical passes: {flushes_per_pass:?}"
        );
        println!(
            "deletion_ordering_objects_{count}_flushes_per_pass {}",
            flushes_per_pass.first().unwrap()
        );
    }
    println!("deletion_ordering_iterations {iterations}");
}
