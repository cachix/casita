//! Shared local workload for the standalone build cache probes.

use super::*;
use crate::gc_timing::Timings;
use std::time::Instant;

// Each group is one build tree and its independently reusable compiler outputs.
const GROUP: usize = 16;
const BATCH: usize = 512;
const FILE_BYTES: usize = 4096;

fn output(build: usize, file: usize) -> [u8; FILE_BYTES] {
    let mut bytes = [0; FILE_BYTES];
    blake3::Hasher::new()
        .update(format!("build {build} file {file}").as_bytes())
        .finalize_xof()
        .fill(&mut bytes);
    bytes
}

fn build_name(build: usize) -> RootName {
    format!("build/{build:04}").parse().unwrap()
}

type Local = Repository<crate::ChunkedBlobStore, crate::TursoMetadataStore>;

async fn populate(repo: &Local, count: usize, release: &RootName) -> u128 {
    let session = repo.mutation_session().await.unwrap();
    let mut publication = 0;
    assert!(count.is_multiple_of(BATCH) && BATCH.is_multiple_of(GROUP));
    for start in (0..count).step_by(BATCH) {
        let mut objects = Vec::with_capacity(BATCH);
        let mut batch = RootBatch::new();
        for build in start / GROUP..(start + BATCH) / GROUP {
            let mut entries = Vec::new();
            for file in 0..GROUP - 1 {
                let blob = session.stage_blob(&output(build, file)).await.unwrap();
                entries.push((
                    PathComponent::try_from(format!("{file}.o").as_str()).unwrap(),
                    Node::File {
                        digest: blob.record().payload(),
                        size: FILE_BYTES as u64,
                        executable: false,
                    },
                ));
                let name: RootName = format!("compiler/{build:04}/{file:02}").parse().unwrap();
                batch.expect(name.clone(), None).set_with_retention(
                    name,
                    blob.record().key().clone(),
                    RootRetention::Evictable,
                );
                objects.push(blob);
            }
            let tree = Directory::try_from_iter(entries).unwrap();
            let tree = session.stage_directory(&tree).await.unwrap();
            let target = tree.record().key().clone();
            if build == 0 {
                batch.expect(release.clone(), None).set_with_retention(
                    release.clone(),
                    target.clone(),
                    RootRetention::Permanent,
                );
            }
            let name = build_name(build);
            batch.expect(name.clone(), None).set_with_retention(
                name,
                target,
                RootRetention::Evictable,
            );
            objects.push(tree);
        }
        let expected = BATCH + usize::from(start == 0);
        let started = Instant::now();
        let result = session.publish_root_batch(objects, batch).await.unwrap();
        publication += started.elapsed().as_nanos();
        let ConditionalPublishResult::Committed(commit) = result else {
            panic!("new cache names must be absent");
        };
        assert_eq!(
            (commit.roots_changed, commit.objects_inserted),
            (expected, BATCH)
        );
    }
    publication
}

// Exact test selection gives the tracing subscriber one pressure loop at a time.
// Drain the trace outside the measured interval, before checkout or integrity work.
fn record_profile(timings: &Timings, label: &str, window: &str, start: Instant) {
    let events = serde_json::json!({
        "phases": timings.take(start),
        "ledger": timings.take_ledger(),
    });
    println!("vacuum_profile {label} {window} {events}");
}

#[derive(Clone, Copy)]
enum Case {
    Snapshot,
    Selected,
    Doubling,
    Paired,
}

async fn run_case(count: usize, case: Case, iteration: usize, timings: Option<&Timings>) {
    let directory = tempfile::tempdir().unwrap();
    let repo = Repository::local(directory.path()).await.unwrap();
    let release = RootName::try_from("release").unwrap();
    let selected = !matches!(case, Case::Snapshot);
    let (scope, growth): (_, Option<&[usize]>) = match case {
        Case::Snapshot => ("snapshot", None),
        Case::Selected => ("selected", None),
        Case::Doubling => ("doubling", Some(&[1, 2, 4, 8, 16, 32, 64, 128])),
        Case::Paired => ("paired", Some(&[1, 6, 24, 96, 128])),
    };
    let label = format!("cache_{count}_{scope}_i{iteration}");
    let publication = populate(&repo, count, &release).await;
    println!("{label}_publication_nanos {publication}");
    repo.flush().await.unwrap();

    // Sample early, middle and late builds separately from the permanent tree.
    let builds = [1, count / GROUP / 2, count / GROUP - 1];
    let mut hold = repo.owned_retention_hold().await.unwrap();
    let mut results = Vec::new();
    for build in builds {
        results.push(
            hold.snapshot()
                .root(&build_name(build))
                .await
                .unwrap()
                .unwrap(),
        );
    }
    if selected {
        let keys = results.iter().cloned().collect::<BTreeSet<_>>();
        let started = Instant::now();
        hold.retain_only(keys).await.unwrap();
        println!("{label}_narrow_nanos {}", started.elapsed().as_nanos());
    }
    crate::flush_repository_leases().await.unwrap();

    if let Some(growth) = growth {
        // Record cumulative elapsed time at each point where the caller
        // could observe recovery. Keep printing outside the measured loop.
        let checkpoints = repo.measure_eviction_batches(growth).await;
        let (released, eviction) = *checkpoints.last().unwrap();
        assert_eq!(released, count);
        assert_eq!(checkpoints.len(), growth.len() + count / 256);
        for (roots, nanos) in &checkpoints {
            println!("{label}_through_{roots}_nanos {nanos}");
        }
        println!("{label}_eviction_nanos {eviction}");
        println!("{label}_vacuums {}", checkpoints.len());
    } else {
        // Keep pressure active independently of the size and load of the host disk.
        if let Some(timings) = timings {
            timings.reset();
        }
        let mut probes = 0;
        let started = Instant::now();
        let released = repo
            .evict_roots_until(|| {
                probes += 1;
                std::future::ready(crate::DiskUsage::new(100, 25))
            })
            .await
            .unwrap();
        let eviction = started.elapsed().as_nanos();
        if let Some(timings) = timings {
            record_profile(timings, &label, "pressure", started);
        }
        assert_eq!(released, count);
        assert_eq!(probes - 1, if count == 1024 { 12 } else { 24 });
        println!("{label}_eviction_nanos {eviction}");
        println!("{label}_vacuums {}", probes - 1);
    }
    let live = repo.metadata().snapshot().await.unwrap();
    let roots = live.roots().try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(roots.len(), 1);
    assert_eq!(roots[0].name(), &release);
    let prefix = crate::MetadataKey::new(root_policy::POLICY_NAMESPACE.parse().unwrap(), "");
    assert!(live.scan(&prefix, None, 1).await.unwrap().is_empty());
    let retained = live.objects().try_collect::<Vec<_>>().await.unwrap().len();
    assert_eq!(
        retained,
        if selected {
            GROUP * (1 + builds.len())
        } else {
            count
        }
    );
    drop(live);

    let mut checkout = 0;
    for (build, key) in builds.into_iter().zip(results) {
        let destination = tempfile::tempdir().unwrap();
        let started = Instant::now();
        repo.checkout(&key, destination.path()).await.unwrap();
        checkout += started.elapsed().as_nanos();
        for file in 0..GROUP - 1 {
            let path = destination.path().join(format!("{file}.o"));
            assert_eq!(std::fs::read(path).unwrap(), output(build, file));
        }
    }
    drop(hold);
    crate::flush_repository_leases().await.unwrap();
    if let Some(timings) = timings {
        timings.reset();
    }
    let started = Instant::now();
    let removed = repo.vacuum().await.unwrap().removed.logical_objects;
    let cleanup = started.elapsed().as_nanos();
    if let Some(timings) = timings {
        record_profile(timings, &label, "cleanup", started);
    }
    assert_eq!(removed, retained - GROUP);
    drop(repo);
    let reopened = Repository::local(directory.path()).await.unwrap();
    assert_eq!(
        reopened.root_retention(&release).await.unwrap(),
        Some(RootRetention::Permanent)
    );
    assert!(reopened.fsck().await.unwrap().is_clean());
    // Drain the fsck reader before its temporary repository disappears.
    crate::flush_repository_leases().await.unwrap();

    println!("{label}_retained_objects {retained}");
    println!("{label}_checkout_nanos {checkout}");
    println!("{label}_cleanup_nanos {cleanup}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "performance probe; run through benchmark run build-cache-retention"]
async fn benchmark_build_cache_retention() {
    run_cases([Case::Snapshot, Case::Selected], None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "phase profile; run through benchmark run build-cache-vacuum"]
async fn benchmark_build_cache_vacuum() {
    run_cases([Case::Snapshot, Case::Selected], Some(&Timings::install())).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "batch comparison; run through benchmark run build-cache-batches"]
async fn benchmark_build_cache_batches() {
    run_cases([Case::Doubling, Case::Paired], None).await;
}

async fn run_cases(cases: [Case; 2], timings: Option<&Timings>) {
    let iterations: usize = std::env::var("CASITA_BUILD_CACHE_BENCH_ITERATIONS")
        .unwrap_or_else(|_| "1".into())
        .parse()
        .unwrap();
    assert!(iterations > 0);
    for iteration in 0..iterations {
        for count in [1024, 4096] {
            let mut order = cases;
            if !iteration.is_multiple_of(2) {
                order.reverse();
            }
            for case in order {
                run_case(count, case, iteration, timings).await;
            }
        }
    }
    println!("cache_iterations {iterations}");
}
