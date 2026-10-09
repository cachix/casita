//! Verified reads across absent, flat, legacy flat and paged manifest boundaries.
//! Fixture hashes and final output comparisons stay outside timing; all verified
//! read work, including authentication hashing, stays inside timing.
//! Each warmed iteration reads 64 prepared blobs (one repeated identity for the
//! empty case). Backend and packing vary together: memory-loose vs local-packed.
//! The memory-get-1ms backend simulates request latency: it charges 1 ms per GET
//! or HEAD, as a stand-in for a remote object store. Before timing, each
//! memory-loose case prints the requests one warmed verified read makes:
//! `requests <case>: ...` lines. Request counts are taken on memory-loose only.
use async_trait::async_trait;
use casita::experimental::{BlobId, BlobStore, BlobSync, ChunkId, ChunkMeta, ChunkedBlobStore};
use criterion::{
    BenchmarkGroup, BenchmarkId, Criterion, criterion_group, criterion_main, measurement::WallTime,
};
use futures::{StreamExt, TryStreamExt, stream, stream::BoxStream};
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    local::LocalFileSystem,
    memory::InMemory,
    path::Path,
    throttle::{ThrottleConfig, ThrottledStore},
};
use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::io::AsyncReadExt;

const BACKENDS: [&str; 3] = ["memory-loose", "local-packed", "memory-get-1ms"];

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .max_blocking_threads(64)
        .enable_all()
        .build()
        .unwrap()
}

fn open(
    runtime: &tokio::runtime::Runtime,
    backend: &str,
    directory: &std::path::Path,
) -> (
    Arc<dyn ObjectStore>,
    ChunkedBlobStore,
    Option<Arc<Requests>>,
) {
    let requests = (backend == "memory-loose").then(|| Arc::new(Requests::default()));
    let objects: Arc<dyn ObjectStore> = match backend {
        "memory-loose" => Arc::new(Counted {
            inner: InMemory::new(),
            requests: requests.clone().unwrap(),
        }),
        "local-packed" => Arc::new(LocalFileSystem::new_with_prefix(directory).unwrap()),
        "memory-get-1ms" => Arc::new(ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig {
                wait_get_per_call: Duration::from_millis(1),
                ..Default::default()
            },
        )),
        other => unreachable!("unknown backend {other}"),
    };
    let store = if backend == "local-packed" {
        runtime
            .block_on(ChunkedBlobStore::local_packed(directory))
            .unwrap()
    } else {
        ChunkedBlobStore::new(objects.clone(), Path::default(), 262144)
    };
    (objects, store, requests)
}

/// Request accounting for `memory-loose`: one atomic add per request, the same in
/// every build. Manifest requests are those under `blobs/`.
#[derive(Debug, Default)]
struct Requests {
    manifest_gets: AtomicU64,
    manifest_heads: AtomicU64,
    total: AtomicU64,
}

impl Requests {
    fn take(&self) -> [u64; 3] {
        [&self.manifest_gets, &self.manifest_heads, &self.total]
            .map(|counter| counter.swap(0, Ordering::Relaxed))
    }
}

#[derive(Debug)]
struct Counted {
    inner: InMemory,
    requests: Arc<Requests>,
}

impl fmt::Display for Counted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Counted({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for Counted {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.requests.total.fetch_add(1, Ordering::Relaxed);
        self.inner.put_opts(path, payload, options).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.requests.total.fetch_add(1, Ordering::Relaxed);
        self.inner.put_multipart_opts(path, options).await
    }
    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.requests.total.fetch_add(1, Ordering::Relaxed);
        if path.as_ref().starts_with("blobs/") {
            let counter = if options.head {
                &self.requests.manifest_heads
            } else {
                &self.requests.manifest_gets
            };
            counter.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.get_opts(path, options).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(paths)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

/// Print the requests one warmed verified read of `fixture` makes, outside
/// timing: the second read after the fixtures were written and flushed, which
/// must make the same requests as the first. Counted on `memory-loose` only;
/// other backends are not counted.
fn report_requests(
    runtime: &tokio::runtime::Runtime,
    requests: Option<&Requests>,
    case: &str,
    store: &ChunkedBlobStore,
    (id, expected): &(BlobId, Vec<u8>),
) {
    let Some(requests) = requests else {
        return;
    };
    let counted = || {
        requests.take();
        let actual = runtime.block_on(async {
            let mut reader = store
                .open_verified(id, expected.len() as u64)
                .await
                .unwrap()
                .unwrap();
            let mut actual = Vec::new();
            reader.read_to_end(&mut actual).await.unwrap();
            actual
        });
        assert_eq!(&actual, expected);
        requests.take()
    };
    let first = counted();
    let [gets, heads, total] = counted();
    assert_eq!(first, [gets, heads, total], "{case}: warmed read requests");
    println!("requests {case}: manifest_gets={gets} manifest_heads={heads} total={total}");
}

fn manifest_path(id: &BlobId) -> Path {
    let hex = id.digest().to_hex();
    Path::from(format!("blobs/b3/{}/{}", &hex[..2], hex))
}

async fn fixture(store: &ChunkedBlobStore, ordinal: usize, chunks: usize) -> (BlobId, Vec<u8>) {
    let mut payload = Vec::new();
    let mut manifest = Vec::new();
    for index in 0..chunks {
        let mut bytes = vec![0; 1024];
        for (offset, byte) in bytes.iter_mut().enumerate() {
            *byte =
                (offset.wrapping_mul(73) ^ index.wrapping_mul(31) ^ ordinal.wrapping_mul(17)) as u8;
        }
        bytes[..8].copy_from_slice(&(ordinal as u64).to_le_bytes());
        bytes[8..16].copy_from_slice(&(index as u64).to_le_bytes());
        let meta = ChunkMeta {
            digest: ChunkId::new(blake3::hash(&bytes).into()),
            size: bytes.len() as u64,
        };
        store
            .put_chunk(&meta, zstd::encode_all(bytes.as_slice(), 0).unwrap().into())
            .await
            .unwrap();
        payload.extend_from_slice(&bytes);
        manifest.push(meta);
    }
    let id = BlobId::new(blake3::hash(&payload).into());
    store.put_manifest(&id, manifest).await.unwrap();
    (id, payload)
}

/// Replace a published manifest with the flat encoding older writers used for
/// any length: `u64le` count, then a 32-byte digest and `u64le` size per chunk.
/// The outboard written at publication depends only on the content, so it stays
/// valid.
async fn legacy_flat(objects: &Arc<dyn ObjectStore>, store: &ChunkedBlobStore, id: &BlobId) {
    let chunks = store.chunks(id).await.unwrap().unwrap();
    let mut bytes = (chunks.len() as u64).to_le_bytes().to_vec();
    for chunk in &chunks {
        bytes.extend_from_slice(chunk.digest.digest().as_bytes());
        bytes.extend_from_slice(&chunk.size.to_le_bytes());
    }
    objects.put(&manifest_path(id), bytes.into()).await.unwrap();
}

/// Reads every fixture through authenticated EOF, `concurrency` at a time.
fn reads(
    group: &mut BenchmarkGroup<'_, WallTime>,
    runtime: &tokio::runtime::Runtime,
    id: BenchmarkId,
    store: &ChunkedBlobStore,
    fixtures: &[(BlobId, Vec<u8>)],
    concurrency: usize,
) {
    group.bench_function(id, |b| {
        b.iter_custom(|iterations| {
            runtime.block_on(async {
                let mut elapsed = Duration::ZERO;
                for _ in 0..iterations {
                    let started = Instant::now();
                    let actual: Vec<Vec<u8>> = stream::iter(fixtures.iter())
                        .map(|(id, expected)| async {
                            let mut reader = store
                                .open_verified(id, expected.len() as u64)
                                .await?
                                .unwrap();
                            let mut actual = Vec::with_capacity(expected.len());
                            reader.read_to_end(&mut actual).await?;
                            Ok::<_, casita::experimental::Error>(actual)
                        })
                        .buffered(concurrency)
                        .try_collect()
                        .await
                        .unwrap();
                    elapsed += started.elapsed();
                    assert_eq!(actual.len(), fixtures.len());
                    for (actual, (_, expected)) in actual.iter().zip(fixtures) {
                        assert_eq!(actual, expected);
                    }
                }
                elapsed
            })
        });
    });
}

fn verified_manifest_reads(c: &mut Criterion) {
    let runtime = runtime();
    let mut group = c.benchmark_group("verified_manifest_reads");
    group
        .sample_size(10)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(1));
    for backend in BACKENDS {
        // Explicit chunk counts cover both sides of the 64-entry flat/page boundary.
        // Empty payloads have a real flat manifest; one self chunk elides it.
        // `legacy` rewrites the manifest flat, as older writers did for any
        // length: the one form longer than the verified reader's single
        // manifest request. The probe returns 64 rows; the rest are read 256
        // at a time, so 65, 256, 257 and 320 rows take one further manifest
        // read and 321 rows take two.
        for (chunks, legacy) in [
            (0usize, false),
            (1, false),
            (2, false),
            (63, false),
            (64, false),
            (65, false),
            (65, true),
            (256, true),
            (257, true),
            (320, true),
            (321, true),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let (objects, store, requests) = open(&runtime, backend, directory.path());
            let fixtures: Vec<_> = runtime.block_on(async {
                let mut fixtures = Vec::new();
                for ordinal in 0..64 {
                    let (id, payload) = fixture(&store, ordinal, chunks).await;
                    if legacy {
                        legacy_flat(&objects, &store, &id).await;
                    }
                    fixtures.push((id, payload));
                }
                store.flush().await.unwrap();
                fixtures
            });
            // Verify the intended physical format, rather than assuming the fixture
            // construction happened to cross the desired branch. The layout
            // constants are private to casita, so this spells out its frozen
            // encodings: an 8-byte count and 40-byte rows for a flat manifest,
            // which the writer produces for up to 64 rows and `legacy` for any
            // count, and a 56-byte `CASPAGE1` descriptor for a paged one.
            runtime.block_on(async {
                match objects.get(&manifest_path(&fixtures[0].0)).await {
                    Err(object_store::Error::NotFound { .. }) => assert_eq!(chunks, 1),
                    Ok(object) => {
                        assert_ne!(chunks, 1, "a single self chunk must elide its manifest");
                        let bytes = object.bytes().await.unwrap();
                        if chunks <= 64 || legacy {
                            assert_eq!(bytes.len(), 8 + chunks * 40);
                            assert_eq!(
                                u64::from_le_bytes(bytes[..8].try_into().unwrap()),
                                chunks as u64
                            );
                        } else {
                            assert_eq!(bytes.len(), 56);
                            assert!(bytes.starts_with(b"CASPAGE1"));
                        }
                    }
                    Err(error) => panic!("manifest fixture: {error}"),
                }
            });
            let parameter = if legacy {
                format!("{chunks}-legacy-flat")
            } else {
                chunks.to_string()
            };
            report_requests(
                &runtime,
                requests.as_deref(),
                &format!("verified_manifest_reads/{backend}/{parameter}"),
                &store,
                &fixtures[0],
            );
            for concurrency in [1usize, 64] {
                // Under request latency, one reader at a time over 63 or more
                // chunks costs seconds per iteration and measures chunk GETs;
                // 64 readers keep both sides of the boundary affordable.
                if backend == "memory-get-1ms" && chunks > 2 && concurrency == 1 {
                    continue;
                }
                let id = BenchmarkId::new(format!("{backend}/readers_{concurrency}"), &parameter);
                reads(&mut group, &runtime, id, &store, &fixtures, concurrency);
            }
        }
    }
    group.finish();
}

// Each fixture is one self-addressed chunk. Both sides of the Bao group
// boundary are measured; larger reads retain the proof encode/decode path.
fn verified_bare_group_reads(c: &mut Criterion) {
    let runtime = runtime();
    let mut group = c.benchmark_group("verified_bare_group_reads");
    group
        .sample_size(10)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(1));
    for backend in BACKENDS {
        for size in [1usize, 16383, 16384, 16385, 32768] {
            // Under request latency, the group boundary is enough.
            if backend == "memory-get-1ms" && !matches!(size, 16384 | 16385) {
                continue;
            }
            let directory = tempfile::tempdir().unwrap();
            let (objects, store, requests) = open(&runtime, backend, directory.path());
            let fixtures: Vec<_> = runtime.block_on(async {
                let mut fixtures = Vec::new();
                for ordinal in 0..64usize {
                    let bytes: Vec<_> = (0..size)
                        .map(|offset| (offset.wrapping_mul(73) ^ ordinal.wrapping_mul(17)) as u8)
                        .collect();
                    let id = store.put_slice(&bytes).await.unwrap();
                    assert_eq!(id, BlobId::new(blake3::hash(&bytes).into()));
                    assert!(matches!(
                        objects.head(&manifest_path(&id)).await,
                        Err(object_store::Error::NotFound { .. })
                    ));
                    fixtures.push((id, bytes));
                }
                store.flush().await.unwrap();
                fixtures
            });
            report_requests(
                &runtime,
                requests.as_deref(),
                &format!("verified_bare_group_reads/{backend}/{size}"),
                &store,
                &fixtures[0],
            );
            for concurrency in [1usize, 64] {
                let id = BenchmarkId::new(format!("{backend}/readers_{concurrency}"), size);
                reads(&mut group, &runtime, id, &store, &fixtures, concurrency);
            }
        }
    }
    group.finish();
}

criterion_group!(benches, verified_manifest_reads, verified_bare_group_reads);
criterion_main!(benches);
