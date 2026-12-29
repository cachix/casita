//! Cold raw intake, first native receipt, warm/reopened reuse, and explicit audit.
use casita::{
    MetadataChange, NarHashAlgorithm, NarHashMethod, NarRequirements, Repository, ensure_nar,
    import::{FilesystemNarImport, NarImport},
    scrub_nar,
};
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use sha2::{Digest, Sha256, Sha512};
use std::time::{Duration, Instant};

#[path = "../../../benchmarks/fixtures/nar_import.rs"]
#[allow(dead_code)]
mod fixture;

/// Steady-state costs of capturing and comparing the invalidation generation.
/// Both revisions run this identical fixture through the public repository API.
fn generation(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut group = c.benchmark_group("nar_generation");
    group
        .sample_size(20)
        .warm_up_time(Duration::from_millis(200))
        .measurement_time(Duration::from_secs(2));
    for (backend, files) in [("local", 1), ("local", 256), ("memory", 1)] {
        let bytes = fixture::archive(files, 1024);
        let hash = Sha256::digest(&bytes);
        let data = tempfile::tempdir().unwrap();
        let repo = if backend == "local" {
            runtime.block_on(Repository::local(data.path())).unwrap()
        } else {
            Repository::memory().unwrap()
        };
        let report = runtime
            .block_on(repo.import(NarImport::new(bytes.as_slice())))
            .unwrap();
        let second =
            (backend == "local").then(|| runtime.block_on(Repository::local(data.path())).unwrap());
        let second_reader = second
            .as_ref()
            .map(|repo| runtime.block_on(repo.retained_reader()).unwrap());
        for operation in ["cached", "raw-dedup", "second-handle-cached", "scrub"] {
            if operation == "second-handle-cached" && second_reader.is_none() {
                continue;
            }
            let reader = if operation == "second-handle-cached" {
                second_reader.as_ref().unwrap()
            } else {
                report.reader()
            };
            // Establish the same warm availability state before either binary
            // is timed. Opening repositories and acquiring holds are excluded.
            runtime
                .block_on(ensure_nar(
                    reader,
                    report.root(),
                    &NarRequirements::default(),
                ))
                .unwrap();
            group.bench_function(
                BenchmarkId::new(format!("{backend}-{operation}"), files),
                |b| {
                    b.iter_custom(|count| {
                        runtime.block_on(async {
                            let mut elapsed = Duration::ZERO;
                            for _ in 0..count {
                                let start = Instant::now();
                                let measured = if operation == "raw-dedup" {
                                    repo.import(NarImport::new(bytes.as_slice())).await.unwrap()
                                } else if operation == "scrub" {
                                    scrub_nar(reader, report.root(), &NarRequirements::default())
                                        .await
                                        .unwrap()
                                } else {
                                    ensure_nar(reader, report.root(), &NarRequirements::default())
                                        .await
                                        .unwrap()
                                };
                                elapsed += start.elapsed();
                                assert_eq!(measured.nar_sha256(), hash.as_slice());
                                assert_eq!(measured.nar_size(), bytes.len() as u64);
                                assert_eq!(
                                    measured.stats().encoding_passes,
                                    u64::from(operation == "scrub")
                                );
                                assert_eq!(
                                    measured.stats().hash_payload_bytes,
                                    if matches!(operation, "raw-dedup" | "scrub") {
                                        (files * 1024) as u64
                                    } else {
                                        0
                                    }
                                );
                                if !matches!(operation, "raw-dedup" | "scrub") {
                                    assert!(measured.stats().association_hit);
                                }
                            }
                            elapsed
                        })
                    });
                },
            );
            // Every case also verifies the physical representation, outside
            // timing, rather than checking only its cached association.
            let scrub = runtime
                .block_on(scrub_nar(
                    reader,
                    report.root(),
                    &NarRequirements::default(),
                ))
                .unwrap();
            assert_eq!(scrub.nar_sha256(), hash.as_slice());
            assert_eq!(scrub.nar_size(), bytes.len() as u64);
        }
    }
    group.finish();
}

fn partial(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut group = c.benchmark_group("nar_partial");
    group
        .sample_size(10)
        .warm_up_time(Duration::from_millis(100))
        .measurement_time(Duration::from_millis(500));
    for backend in ["local", "memory"] {
        for files in [1, 256] {
            let bytes = fixture::archive(files, 1024);
            let sha256 = Sha256::digest(&bytes);
            let sha512 = Sha512::digest(&bytes);
            let requirements =
                NarRequirements::default().hash(NarHashMethod::Nar, NarHashAlgorithm::Sha512);
            group.bench_function(BenchmarkId::new(backend, files), |b| {
                b.iter_custom(|count| {
                    runtime.block_on(async {
                        let mut elapsed = Duration::ZERO;
                        for _ in 0..count {
                            // Each sample starts with SHA-256 only. Reusing this
                            // repository would turn later iterations into full hits.
                            let data = tempfile::tempdir().unwrap();
                            let repo = if backend == "local" {
                                Repository::local(data.path()).await.unwrap()
                            } else {
                                Repository::memory().unwrap()
                            };
                            let imported =
                                repo.import(NarImport::new(bytes.as_slice())).await.unwrap();
                            assert!(
                                imported
                                    .hash(NarHashMethod::Nar, NarHashAlgorithm::Sha512)
                                    .is_none()
                            );
                            let warm = ensure_nar(
                                imported.reader(),
                                imported.root(),
                                &NarRequirements::default(),
                            )
                            .await
                            .unwrap();
                            assert!(warm.stats().association_hit);
                            let start = Instant::now();
                            let measured =
                                ensure_nar(imported.reader(), imported.root(), &requirements)
                                    .await
                                    .unwrap();
                            elapsed += start.elapsed();
                            assert_eq!(measured.nar_sha256(), sha256.as_slice());
                            assert_eq!(measured.nar_size(), bytes.len() as u64);
                            assert_eq!(
                                measured
                                    .hash(NarHashMethod::Nar, NarHashAlgorithm::Sha512)
                                    .unwrap(),
                                sha512.as_slice()
                            );
                            assert!(!measured.stats().association_hit);
                            assert_eq!(measured.stats().encoding_passes, 1);
                            assert_eq!(measured.stats().hash_payload_bytes, (files * 1024) as u64);
                            let cached =
                                ensure_nar(imported.reader(), imported.root(), &requirements)
                                    .await
                                    .unwrap();
                            assert!(cached.stats().association_hit);
                            assert_eq!(cached.stats().hash_payload_bytes, 0);
                            assert_eq!(
                                cached
                                    .hash(NarHashMethod::Nar, NarHashAlgorithm::Sha512)
                                    .unwrap(),
                                sha512.as_slice()
                            );
                            let scrub =
                                scrub_nar(imported.reader(), imported.root(), &requirements)
                                    .await
                                    .unwrap();
                            assert_eq!(
                                scrub
                                    .hash(NarHashMethod::Nar, NarHashAlgorithm::Sha512)
                                    .unwrap(),
                                sha512.as_slice()
                            );
                        }
                        elapsed
                    })
                });
            });
        }
    }
    group.finish();
}

fn associations(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let source = tempfile::tempdir().unwrap();
    std::fs::write(source.path().join("hello"), b"hello\n").unwrap();
    let data = tempfile::tempdir().unwrap();
    let repo = runtime.block_on(Repository::local(data.path())).unwrap();
    let report = runtime
        .block_on(repo.import(FilesystemNarImport::new(source.path())))
        .unwrap();
    let hash = report.nar_sha256().to_vec();
    let casita::Node::Directory { digest, .. } = report.root() else {
        panic!("directory")
    };
    runtime
        .block_on(repo.commit(
            vec![],
            vec![MetadataChange::SetRoot {
                name: "benchmark".try_into().unwrap(),
                target: casita::ObjectKey::directory(*digest),
            }],
        ))
        .unwrap();
    let mut group = c.benchmark_group("nar_associations");
    group
        .sample_size(10)
        .warm_up_time(Duration::from_millis(100))
        .measurement_time(Duration::from_secs(1));
    for kind in ["warm", "scrub", "reopen", "native-warm"] {
        group.bench_function(kind, |b| {
            b.iter_custom(|count| {
                runtime.block_on(async {
                    let mut elapsed = Duration::ZERO;
                    for _ in 0..count {
                        let start = Instant::now();
                        let measured = match kind {
                            "scrub" => scrub_nar(
                                report.reader(),
                                report.root(),
                                &NarRequirements::default(),
                            )
                            .await
                            .unwrap(),
                            "native-warm" => repo
                                .import(FilesystemNarImport::new(source.path()))
                                .await
                                .unwrap(),
                            "reopen" => {
                                let reopened = Repository::local(data.path()).await.unwrap();
                                let reader = reopened.retained_reader().await.unwrap();
                                ensure_nar(&reader, report.root(), &NarRequirements::default())
                                    .await
                                    .unwrap()
                            }
                            _ => ensure_nar(
                                report.reader(),
                                report.root(),
                                &NarRequirements::default(),
                            )
                            .await
                            .unwrap(),
                        };
                        elapsed += start.elapsed();
                        assert_eq!(measured.nar_sha256(), hash);
                        assert_eq!(measured.stats().encoding_passes, u64::from(kind == "scrub"));
                        assert_eq!(
                            measured.stats().hash_payload_bytes,
                            if kind == "scrub" { 6 } else { 0 }
                        );
                    }
                    elapsed
                })
            })
        });
    }
    group.bench_function("raw", |b| {
        b.iter_custom(|count| {
            runtime.block_on(async {
                let mut elapsed = Duration::ZERO;
                for _ in 0..count {
                    let repo = Repository::memory().unwrap();
                    let start = Instant::now();
                    let measured = repo
                        .import(NarImport::new(
                            include_bytes!("../tests/fixtures/nar/hello.nar").as_slice(),
                        ))
                        .await
                        .unwrap();
                    elapsed += start.elapsed();
                    assert_eq!(measured.stats().encoding_passes, 0);
                    assert_eq!(measured.stats().hash_payload_bytes, 6);
                    assert_eq!(measured.nar_size(), 120);
                    assert_eq!(
                        measured.nar_sha256(),
                        &[
                            0x1c, 0x37, 0xd0, 0x1a, 0xf4, 0x0b, 0xe2, 0xe8, 0x06, 0x91, 0xde, 0x3c,
                            0xc3, 0xdf, 0x44, 0x37, 0x7a, 0x69, 0x9a, 0xfb, 0xb1, 0x7c, 0x68, 0xf0,
                            0x80, 0x96, 0x4b, 0x2f, 0xd0, 0x71, 0xfc, 0x13,
                        ]
                    );
                }
                elapsed
            })
        })
    });
    group.bench_function("native-cold", |b| {
        b.iter_custom(|count| {
            runtime.block_on(async {
                let mut elapsed = Duration::ZERO;
                for _ in 0..count {
                    let repo = Repository::memory().unwrap();
                    let start = Instant::now();
                    let measured = repo
                        .import(FilesystemNarImport::new(source.path()))
                        .await
                        .unwrap();
                    elapsed += start.elapsed();
                    assert_eq!(measured.nar_sha256(), hash);
                    assert_eq!(measured.stats().encoding_passes, 1);
                    assert_eq!(measured.stats().hash_payload_bytes, 6);
                }
                elapsed
            })
        })
    });
    group.finish();
}

#[cfg(unix)]
fn cpu_ns() -> u64 {
    use rustix::time::{ClockId, clock_gettime};
    let now = clock_gettime(ClockId::ProcessCPUTime);
    now.tv_sec as u64 * 1_000_000_000 + now.tv_nsec as u64
}

// A changed file, a warm association and a cold repository are distinct.
fn filesystem_files(c: &mut Criterion) {
    let profile = std::env::var_os("CASITA_PROFILE_FILES").is_some();
    let trace = std::env::var_os("CASITA_TRACE_FILES").is_some();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut group = c.benchmark_group("nar_filesystem_files");
    group
        .sample_size(12)
        .warm_up_time(Duration::from_millis(150))
        .measurement_time(Duration::from_secs(1));
    for (backend, warm, size) in [
        ("local", false, 1536),
        ("local", true, 1536),
        ("local", false, 42001),
        ("local", false, 1 << 20),
        ("memory", false, 1536),
        ("memory", false, 65535),
        ("memory", false, 65536),
        ("memory", false, 65537),
        ("memory", false, 1 << 20),
    ] {
        let variant = if warm { "warm" } else { "changed" };
        let label = format!("{backend}-{variant}");
        group.bench_function(BenchmarkId::new(&label, size), |b| {
            b.iter_custom(|count| {
                runtime.block_on(async {
                    let source = tempfile::tempdir().unwrap();
                    let path = source.path().join("object");
                    let data = tempfile::tempdir().unwrap();
                    let repo = if backend == "local" {
                        Repository::local(data.path()).await.unwrap()
                    } else {
                        Repository::memory().unwrap()
                    };
                    let mut contents = vec![0; size];
                    blake3::Hasher::new().finalize_xof().fill(&mut contents);
                    std::fs::write(&path, &contents).unwrap();
                    drop(repo.import(FilesystemNarImport::new(&path)).await.unwrap());
                    let mut elapsed = Duration::ZERO;
                    let mut verification = Duration::ZERO;
                    #[cfg(unix)]
                    let mut cpu = 0;
                    let mut passes = 0;
                    let mut payload = 0;
                    for i in 1..=count {
                        if !warm {
                            contents[..8].copy_from_slice(&i.to_le_bytes());
                            std::fs::write(&path, &contents).unwrap();
                        }
                        let expected = nix_archive::nar::hash_regular(&contents, false);
                        if trace {
                            eprintln!("FILES_BEGIN {label} {size}");
                        }
                        #[cfg(unix)]
                        let cpu_start = profile.then(cpu_ns);
                        let start = Instant::now();
                        let report = repo.import(FilesystemNarImport::new(&path)).await.unwrap();
                        elapsed += start.elapsed();
                        #[cfg(unix)]
                        if let Some(start) = cpu_start {
                            cpu += cpu_ns() - start;
                        }
                        if trace {
                            eprintln!("FILES_END");
                        }
                        let stats = report.stats();
                        verification += stats.verification_time;
                        passes += stats.encoding_passes;
                        payload += stats.hash_payload_bytes;
                        assert_eq!(report.nar_size(), expected.size);
                        assert_eq!(report.nar_sha256(), expected.sha256);
                        assert_eq!(stats.association_hit, warm);
                        assert_eq!(stats.hash_payload_bytes, if warm { 0 } else { size as u64 });
                        if i == count {
                            let audit = scrub_nar(
                                report.reader(),
                                report.root(),
                                &NarRequirements::default(),
                            )
                            .await
                            .unwrap();
                            assert_eq!(audit.nar_sha256(), expected.sha256);
                            assert_eq!(audit.nar_size(), expected.size);
                            assert_eq!(audit.stats().hash_payload_bytes, size as u64);
                        }
                    }
                    if profile {
                        #[cfg(not(unix))]
                        let cpu = "unavailable";
                        eprintln!(
                            "FILES {label} {size} {count} {} {} {passes} {payload} {cpu}",
                            elapsed.as_nanos(),
                            verification.as_nanos()
                        );
                    }
                    repo.flush().await.unwrap();
                    elapsed
                })
            })
        });
    }
    group.finish();
}

criterion_group!(benches, associations, generation, partial, filesystem_files);
criterion_main!(benches);
