//! Path conflict checks and forward hardlink resolution in full tar imports.

mod bench_util;

use std::time::{Duration, Instant};

use casita::experimental::{
    BlobId, BlobStore, Directory, MetadataStore, Node, PathComponent, Repository,
};
use casita::import::{Importer, TarImport};
use casita::{ObjectKey, RootName};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use tar::{Builder, EntryType, Header};

const BODY: &[u8] = b"data";

fn archive(entries: usize, chain: bool) -> Vec<u8> {
    let mut builder = Builder::new(Vec::new());
    for index in 0..entries {
        let mut header = Header::new_ustar();
        header.set_mode(0o755);
        // Padded names force the longest unresolved chain in sorted order.
        let path = format!("file-{index:04}");
        if chain && index + 1 < entries {
            header.set_entry_type(EntryType::Link);
            header
                .set_link_name(format!("file-{:04}", index + 1))
                .unwrap();
            header.set_size(0);
            builder.append_data(&mut header, path, &[][..]).unwrap();
        } else {
            header.set_size(BODY.len() as u64);
            builder.append_data(&mut header, path, BODY).unwrap();
        }
    }
    builder.into_inner().unwrap()
}

fn tar_scaling(c: &mut Criterion) {
    let runtime = bench_util::runtime();
    let digest = BlobId::new(blake3::hash(BODY).into());
    let name = RootName::try_from("tar/scaling").unwrap();
    let mut group = c.benchmark_group("tar_scaling");
    group.sample_size(10);
    for entries in [256, 1024, 4096] {
        let directory = Directory::try_from_iter((0..entries).map(|index| {
            (
                PathComponent::try_from(format!("file-{index:04}")).unwrap(),
                Node::File {
                    digest,
                    size: BODY.len() as u64,
                    executable: true,
                },
            )
        }))
        .unwrap();
        let expected = ObjectKey::directory(directory.digest());
        group.throughput(Throughput::Elements(entries as u64));
        for (shape, chain) in [("flat", false), ("forward-chain", true)] {
            let bytes = archive(entries, chain);
            let files = if chain { 1 } else { entries };
            group.bench_function(BenchmarkId::new(shape, entries), |b| {
                b.iter_custom(|iterations| {
                    runtime.block_on(async {
                        let mut elapsed = Duration::ZERO;
                        for _ in 0..iterations {
                            let repo = Repository::memory().unwrap();
                            let request = TarImport::new(bytes.as_slice(), name.clone());
                            let start = Instant::now();
                            let report = request.import(&repo).await.unwrap();
                            elapsed += start.elapsed();
                            assert_eq!(report.entries, entries);
                            assert_eq!(report.files, files);
                            assert_eq!(report.hardlinks, entries - files);
                            assert_eq!(report.file_bytes, (files * BODY.len()) as u64);
                            assert_eq!(report.root, expected);
                            let snapshot = repo.metadata().snapshot().await.unwrap();
                            assert_eq!(
                                snapshot.root(&name).await.unwrap().as_ref(),
                                Some(&expected)
                            );
                            assert_eq!(
                                repo.payloads().read_to_vec(&digest).await.unwrap().unwrap(),
                                BODY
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

criterion_group!(benches, tar_scaling);
criterion_main!(benches);
