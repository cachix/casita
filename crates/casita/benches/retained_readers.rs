//! Run with `benchmark run retained-readers`; every timing checks payload bytes.
use casita::experimental::{MetadataStore, Repository as CoreRepository, flush_repository_leases};
use serde_json::json;
use std::{
    fs,
    path::Path,
    process::Command,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};
use tokio::io::{AsyncRead, AsyncReadExt};

type Stream = Box<dyn AsyncRead + Unpin + Send>;

async fn scenario(process_owned: bool, fanout: usize, gc: bool, iterations: usize) {
    let directory = tempfile::tempdir().unwrap();
    let repo = casita::Repository::local(directory.path()).await.unwrap();
    let core = CoreRepository::local(directory.path()).await.unwrap();
    let root = "sentinel".parse().unwrap();
    let expected = vec![42; 4096];
    let key = repo
        .import(casita::import::BlobImport::new(&expected[..], root))
        .await
        .unwrap();
    repo.flush().await.unwrap();
    let pins = core.metadata().pin_store().await.unwrap();
    if process_owned {
        drop(repo.retained_reader().await.unwrap());
        repo.flush().await.unwrap();
    }
    let durable_path = directory.path().join("casita.sqlite.online-pins");
    let durable_before = std::fs::read(&durable_path).unwrap();
    let before = pins.inventory().await.unwrap().revision;
    let done = AtomicBool::new(false);
    let start = Instant::now();
    let reads = async {
        let mut admissions = Vec::new();
        let mut opens = Vec::new();
        for _ in 0..iterations {
            let admission = Instant::now();
            let mut streams: Vec<Stream> = Vec::new();
            if process_owned {
                let session = repo.retained_reader().await.unwrap();
                admissions.push(admission.elapsed().as_secs_f64());
                let opening = Instant::now();
                for _ in 0..fanout {
                    streams.push(Box::new(session.open(&key).await.unwrap().unwrap()));
                }
                opens.push(opening.elapsed().as_secs_f64());
                drop(session);
            } else {
                let session = core.owned_retention_hold().await.unwrap();
                admissions.push(admission.elapsed().as_secs_f64());
                let opening = Instant::now();
                for _ in 0..fanout {
                    let (_, stream) = session.open_payload(&key).await.unwrap().unwrap();
                    streams.push(Box::new(stream));
                }
                opens.push(opening.elapsed().as_secs_f64());
                drop(session);
            }
            // All readers must share one token; GC can retain released history.
            let inventory = pins.inventory().await.unwrap();
            assert_eq!(inventory.pins.len() - inventory.retired.len(), 1);
            for mut stream in streams {
                let mut bytes = Vec::new();
                stream.read_to_end(&mut bytes).await.unwrap();
                assert_eq!(bytes, expected);
            }
            // Wait for dropped readers between sessions. A full checkpoint
            // can race the collector's live snapshot, so do it after join.
            flush_repository_leases().await.unwrap();
        }
        done.store(true, Ordering::Release);
        (admissions, opens)
    };
    let collector = async {
        let mut passes = 0;
        while gc && !done.load(Ordering::Acquire) {
            repo.collect().await.unwrap();
            passes += 1;
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        passes
    };
    let ((mut admissions, opens), passes) = tokio::join!(reads, collector);
    let seconds = start.elapsed().as_secs_f64();
    repo.flush().await.unwrap();
    let after = pins.inventory().await.unwrap();
    assert!(after.pins.is_empty());
    if process_owned && !gc {
        assert_eq!(std::fs::read(&durable_path).unwrap(), durable_before);
    }
    assert!(!gc || passes > 0);
    assert!(repo.fsck().await.unwrap().is_clean());
    repo.flush().await.unwrap();
    admissions.sort_by(f64::total_cmp);
    println!(
        "{}",
        json!({
            "ownership": if process_owned { "process" } else { "durable" },
            "readers_per_session": fanout, "concurrent_gc": gc, "iterations": iterations,
            "payload_bytes": expected.len(), "wall_seconds": seconds,
            "admission_p50_seconds": admissions[iterations / 2],
            "admission_p95_seconds": admissions[(iterations * 95).div_ceil(100) - 1],
            "open_seconds_per_reader": opens.iter().sum::<f64>() / (fanout * iterations) as f64,
            "ledger_revision_changes": after.revision - before, "gc_passes": passes,
            "correctness": "passed"
        })
    );
}

fn payload(index: usize) -> Vec<u8> {
    (index as u64).to_le_bytes().repeat(512)
}

fn name(index: usize) -> casita::RootName {
    format!("publication/{index}").parse().unwrap()
}

async fn populate(path: &Path, publications: usize) {
    let repo = casita::Repository::local(path).await.unwrap();
    for index in 0..publications {
        let bytes = payload(index);
        repo.import(casita::import::BlobImport::new(&bytes[..], name(index)))
            .await
            .unwrap();
    }
    repo.flush().await.unwrap();
    drop(repo);
    // Time the first open separately. Cleanup can initialize the pin
    // ledger, so the two reader cases below use a fresh snapshot.
    let marker = path.join("blobs/pack-index-reclaim-needed");
    assert!(marker.try_exists().unwrap());
    let indexes = path.join("blobs/pack-indexes/b3");
    let before = count_objects(&indexes);
    let started = Instant::now();
    let repo = casita::Repository::local(path).await.unwrap();
    let open = started.elapsed();
    assert!(!marker.try_exists().unwrap());
    let after = count_objects(&indexes);
    assert!(after < before, "cleanup removed no obsolete index objects");
    repo.flush().await.unwrap();
    println!(
        "{}",
        json!({
            "scenario": "cleanup", "publications": publications, "indexes_removed": before - after,
            "repository_open_seconds": open.as_secs_f64(), "correctness": "passed"
        })
    );
}

fn count_objects(prefix: &Path) -> usize {
    fs::read_dir(prefix)
        .unwrap()
        .flat_map(|shard| fs::read_dir(shard.unwrap().path()).unwrap())
        .filter(|entry| entry.as_ref().unwrap().file_type().unwrap().is_file())
        .count()
}

async fn measure_reopen(path: &Path, publications: usize) {
    let ledger = path.join("casita.sqlite.online-pins");
    let initialized = ledger.exists();
    let started = Instant::now();
    let repo = casita::Repository::local(path).await.unwrap();
    let open = started.elapsed();
    assert_eq!(
        ledger.exists(),
        initialized,
        "open changed the ledger state"
    );
    let started = Instant::now();
    let reader = repo.retained_reader().await.unwrap();
    let admission = started.elapsed();
    assert!(ledger.is_file());

    let packs = count_objects(&path.join("blobs/packs/b3"));
    assert!(packs >= publications);
    assert_eq!(reader.roots().await.unwrap().len(), publications);
    for index in 0..publications {
        let key = reader.root(&name(index)).await.unwrap().unwrap();
        let mut stream = reader.open(&key).await.unwrap().unwrap();
        let mut bytes = Vec::new();
        stream.read_to_end(&mut bytes).await.unwrap();
        assert_eq!(bytes, payload(index));
    }
    drop(reader);
    repo.flush().await.unwrap();
    println!(
        "{}",
        json!({
            "scenario": "reopen", "publications": publications, "packs": packs,
            "ledger_initialized": initialized, "repository_open_seconds": open.as_secs_f64(),
            "first_reader_seconds": admission.as_secs_f64(), "correctness": "passed"
        })
    );
}

fn reopen(runtime: &tokio::runtime::Runtime, publications: usize) {
    assert!(publications > 0);
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source");
    let snapshot = directory.path().join("snapshot");
    runtime.block_on(populate(&source, publications));
    // The closed, checkpointed store has no live holders. Move only durable
    // data so the first process has to create its own pin ledger.
    fs::create_dir(&snapshot).unwrap();
    for entry in ["casita.sqlite", "blobs"] {
        fs::rename(source.join(entry), snapshot.join(entry)).unwrap();
    }
    for initialized in [false, true] {
        assert_eq!(
            snapshot.join("casita.sqlite.online-pins").exists(),
            initialized
        );
        let status = Command::new(std::env::current_exe().unwrap())
            .arg("--measure-reopen")
            .arg(&snapshot)
            .arg(publications.to_string())
            .status()
            .unwrap();
        assert!(status.success());
    }
}

// The GCC snapshot runner gives each process an independently synced clone.
// Keep the two-worker runtime and direct repository calls of the original probe.
#[cfg(target_os = "linux")]
async fn measure_gcc(path: &Path) {
    fn cpu() -> Duration {
        use rustix::time::{ClockId, clock_gettime};
        let now = clock_gettime(ClockId::ProcessCPUTime);
        Duration::new(now.tv_sec as u64, now.tv_nsec as u32)
    }

    let ledger = path.join("casita.sqlite.online-pins");
    let initialized = ledger.try_exists().unwrap();
    let wall = Instant::now();
    let start = cpu();
    let repo = CoreRepository::local(path).await.unwrap();
    let open_cpu = cpu() - start;
    let open = wall.elapsed();
    assert_eq!(ledger.try_exists().unwrap(), initialized);

    let wall = Instant::now();
    let start = cpu();
    let reader = repo.retained_reader().await.unwrap();
    let retain_cpu = cpu() - start;
    let retain = wall.elapsed();
    assert!(ledger.metadata().unwrap().len() >= 2 * 1024 * 1024);
    let name = "obrador/config/store-dir".parse().unwrap();
    let key = reader.root(&name).await.unwrap().unwrap();
    let mut stream = reader.open(&key).await.unwrap().unwrap();
    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).await.unwrap();
    assert_eq!(bytes, b"/nix/store");
    drop(stream);
    drop(reader);
    repo.flush().await.unwrap();
    println!(
        "{}",
        json!({
            "scenario": "gcc-reopen", "ledger_initialized": initialized,
            "repository_open_cpu_seconds": open_cpu.as_secs_f64(),
            "first_reader_cpu_seconds": retain_cpu.as_secs_f64(),
            "repository_open_seconds": open.as_secs_f64(),
            "first_reader_seconds": retain.as_secs_f64(), "correctness": "passed"
        })
    );
}

fn main() {
    let mut args = std::env::args_os().skip(1);
    let mode = args.next();
    #[cfg(target_os = "linux")]
    if mode.as_deref() == Some("--measure-gcc".as_ref()) {
        let path = args.next().unwrap();
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
            .block_on(measure_gcc(Path::new(&path)));
        return;
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    if mode.is_some_and(|arg| arg == "--measure-reopen") {
        let path = args.next().unwrap();
        let count = args.next().unwrap().into_string().unwrap().parse().unwrap();
        runtime.block_on(measure_reopen(Path::new(&path), count));
        return;
    }
    let sizes =
        std::env::var("CASITA_BENCH_REOPEN_PUBLICATIONS").unwrap_or_else(|_| "1,4,16".into());
    for count in sizes.split(',') {
        reopen(&runtime, count.parse().unwrap());
    }
    if std::env::args_os().any(|arg| arg == "--reopen") {
        return;
    }
    let iterations = std::env::var("CASITA_BENCH_RETAINED_ITERATIONS")
        .map(|value| value.parse::<usize>().unwrap())
        .unwrap_or(30);
    assert!(iterations > 0);
    runtime.block_on(async {
        for process_owned in [false, true] {
            for fanout in [1, 32] {
                for gc in [false, true] {
                    tokio::time::timeout(
                        Duration::from_secs(300),
                        scenario(process_owned, fanout, gc, iterations),
                    )
                    .await
                    .unwrap();
                }
            }
        }
    });
}
