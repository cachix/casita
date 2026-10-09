//! Full collection inventory correctness across spill and frontier boundaries.
use super::*;
use crate::{ChunkedBlobStore, Digest, MemoryMetadataStore};
use std::time::Instant;

const CHUNK_BYTES: usize = 2048;

#[derive(Clone, Copy)]
pub(super) enum PayloadShape {
    Single,
    Repeated(usize),
    Distinct(usize),
    Shared,
}

impl PayloadShape {
    pub(super) fn bytes(self, index: usize) -> Vec<u8> {
        // FastCDC starts scanning after the prefix. Vary only the two
        // tags there so every zero-filled block reaches the maximum size.
        let file = (index as u64 + 1).to_le_bytes();
        let count = match self {
            Self::Single => return file.to_vec(),
            Self::Repeated(n) | Self::Distinct(n) => n,
            Self::Shared => 2,
        };
        let mut bytes = vec![0; count * CHUNK_BYTES];
        for (position, chunk) in bytes.chunks_exact_mut(CHUNK_BYTES).enumerate() {
            if matches!(self, Self::Shared) && position == 1 {
                continue;
            }
            chunk[..8].copy_from_slice(&file);
            if matches!(self, Self::Distinct(_)) {
                chunk[8..16].copy_from_slice(&(position as u64).to_le_bytes());
            }
        }
        bytes
    }
}

use PayloadShape::{Distinct, Repeated, Shared, Single};

async fn inventory_case(
    count: usize,
    shape: PayloadShape,
    memory_limit: usize,
) -> serde_json::Value {
    assert!(count >= 2);
    let temporary = tempfile::tempdir().unwrap();
    let payloads = ChunkedBlobStore::new(
        Arc::new(object_store::memory::InMemory::new()),
        object_store::path::Path::default(),
        1024,
    );
    let mut repository = Repository::new(payloads, MemoryMetadataStore::new().unwrap());
    // Fixture publication is outside the measurement. Restore the production
    // limit before planning so large cases exercise the same collection policy.
    let batch_limit = repository.limits.max_batch_objects;
    repository.limits.max_batch_objects = batch_limit.max(count + 6);
    let mutation = repository.mutation_session().await.unwrap();
    let mut staged = Vec::new();
    let mut entries = Vec::new();
    let mut live = Vec::new();
    for index in 0..count {
        let layout = if index + 1 == count { Single } else { shape };
        let bytes = layout.bytes(index);
        let blob = mutation.stage_blob(&bytes).await.unwrap();
        let payload = blob.record().payload();
        entries.push((
            PathComponent::try_from(format!("file-{index:08}").as_str()).unwrap(),
            Node::File {
                digest: payload,
                size: bytes.len() as u64,
                executable: false,
            },
        ));
        // Multiple edges to the same object must not change reachability.
        if index % 7 == 0 {
            entries.push((
                PathComponent::try_from(format!("shared-{index:08}").as_str()).unwrap(),
                Node::File {
                    digest: payload,
                    size: bytes.len() as u64,
                    executable: false,
                },
            ));
        }
        live.push((blob.record().clone(), payload, bytes));
        staged.push(blob);
    }
    let directory = Directory::try_from_iter(entries).unwrap();
    let root = mutation.stage_directory(&directory).await.unwrap();
    let root_key = root.record().key().clone();
    let root_record = root.record().clone();
    let root_payload = root.record().payload();
    let root_bytes = directory.encode();
    staged.push(root);
    let mut orphans = Vec::new();
    for index in 0..5u8 {
        let orphan = mutation
            .stage_blob(&Repeated(2).bytes(count + 1 + usize::from(index)))
            .await
            .unwrap();
        orphans.push((orphan.record().key().clone(), orphan.record().payload()));
        staged.push(orphan);
    }
    mutation
        .publish_rooted(
            staged,
            RootName::try_from("live").unwrap(),
            root_key.clone(),
        )
        .await
        .unwrap();
    drop(mutation);
    repository.limits.max_batch_objects = batch_limit;
    crate::flush_repository_leases().await.unwrap();
    let revision = repository.metadata().snapshot().await.unwrap().revision();
    let manifests: BTreeSet<_> = repository
        .payloads()
        .list_blobs()
        .try_collect()
        .await
        .unwrap();
    let mut expected_manifests = BTreeSet::new();
    let mut live_chunks = BTreeSet::new();
    let mut all_payloads = BTreeSet::from([root_payload]);
    let mut shared = None;
    for (index, (_, payload, _)) in live.iter().enumerate() {
        assert!(all_payloads.insert(*payload));
        let chunks = repository
            .payloads()
            .chunks(payload)
            .await
            .unwrap()
            .unwrap();
        let layout = if index + 1 == count { Single } else { shape };
        if !matches!(layout, Single) {
            expected_manifests.insert(*payload);
            assert!(chunks.iter().all(|chunk| chunk.size == CHUNK_BYTES as u64));
        }
        match layout {
            Single => {
                assert_eq!(chunks.len(), 1);
                assert!(live_chunks.insert(chunks[0].digest));
            }
            Repeated(n) => {
                assert_eq!(chunks.len(), n);
                assert!(chunks.iter().all(|chunk| chunk.digest == chunks[0].digest));
                assert!(live_chunks.insert(chunks[0].digest));
            }
            Distinct(n) => {
                assert_eq!(chunks.len(), n);
                for chunk in chunks {
                    assert!(live_chunks.insert(chunk.digest));
                }
            }
            Shared => {
                assert_eq!(chunks.len(), 2);
                assert!(live_chunks.insert(chunks[0].digest));
                assert_ne!(chunks[0].digest, chunks[1].digest);
                assert_eq!(*shared.get_or_insert(chunks[1].digest), chunks[1].digest);
                assert_eq!(live_chunks.insert(chunks[1].digest), index == 0);
            }
        }
    }
    let file_chunks = live_chunks.len();
    let directory_chunks = repository
        .payloads()
        .chunks(&root_payload)
        .await
        .unwrap()
        .unwrap();
    if count == 2 {
        assert_eq!(directory_chunks.len(), 1);
    }
    if directory_chunks.len() > 1 {
        expected_manifests.insert(root_payload);
    }
    live_chunks.extend(directory_chunks.into_iter().map(|chunk| chunk.digest));
    if count == 2 {
        assert_eq!(live_chunks.len(), file_chunks + 1);
    }
    for (_, payload) in &orphans {
        assert!(all_payloads.insert(*payload));
        assert!(
            repository
                .payloads()
                .chunks(payload)
                .await
                .unwrap()
                .unwrap()
                .len()
                >= 2
        );
        expected_manifests.insert(*payload);
    }
    assert_eq!(manifests, expected_manifests);
    assert_eq!(all_payloads.len(), count + 6);
    let before_chunks: BTreeSet<_> = repository
        .payloads()
        .list_chunks()
        .try_collect()
        .await
        .unwrap();
    // Bound every inventory and the widest shared-edge traversal frontier.
    let in_memory_limit = count * 16 + 128 + file_chunks;
    assert!(in_memory_limit > before_chunks.len());
    assert!(in_memory_limit > manifests.len());
    assert!(in_memory_limit > count + count.div_ceil(7) + 1);
    let garbage_chunks = before_chunks.difference(&live_chunks).count();
    assert_eq!(garbage_chunks, 5);
    let spill_directory = temporary.path().join(crate::spill::SPILL_DIRECTORY);
    let repository = repository
        .with_fs_coordination(temporary.path())
        .with_spill_limits(SpillLimits {
            max_memory_objects: memory_limit,
            ..SpillLimits::default()
        });
    let expected = CollectionPreview {
        logical_objects: 5,
        payload_blobs: 5,
        chunks: garbage_chunks,
    };
    let started = Instant::now();
    let plan = repository
        .collection_plan(
            repository.coordination.clone().lock_owned().await,
            repository.exclusive_fs().await.unwrap(),
            true,
        )
        .await
        .unwrap();
    let elapsed = started.elapsed();
    assert_eq!(plan.preview, expected);
    let metrics = plan.logical.area.metrics();
    if memory_limit <= live_chunks.len().max(count + 1) {
        assert!(metrics.files_opened > 0);
    } else if memory_limit >= in_memory_limit {
        assert_eq!(metrics.files_opened, 0);
    }
    plan.logical.protection.collector.finish().await.unwrap();
    drop(plan);
    crate::flush_repository_leases().await.unwrap();
    assert_eq!(
        repository.metadata().snapshot().await.unwrap().revision(),
        revision
    );
    if spill_directory.exists() {
        assert!(
            std::fs::read_dir(&spill_directory)
                .unwrap()
                .next()
                .is_none()
        );
    }
    let outcome = repository.collect().await.unwrap();
    assert_eq!(outcome.removed, expected);
    let snapshot = repository.metadata().snapshot().await.unwrap();
    assert_eq!(snapshot.object(&root_key).await.unwrap(), Some(root_record));
    assert_eq!(
        snapshot
            .root(&RootName::try_from("live").unwrap())
            .await
            .unwrap(),
        Some(root_key)
    );
    assert_eq!(
        repository
            .payloads()
            .read_to_vec(&root_payload)
            .await
            .unwrap()
            .unwrap(),
        root_bytes
    );
    for (key, payload) in orphans {
        assert!(snapshot.object(&key).await.unwrap().is_none());
        assert!(!repository.payloads().has(&payload).await.unwrap());
    }
    for (record, payload, bytes) in live {
        assert_eq!(
            snapshot.object(record.key()).await.unwrap(),
            Some(record.clone())
        );
        assert_eq!(
            repository
                .payloads()
                .read_to_vec(&payload)
                .await
                .unwrap()
                .unwrap(),
            bytes
        );
    }
    let after_chunks: BTreeSet<_> = repository
        .payloads()
        .list_chunks()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(after_chunks, live_chunks);
    if spill_directory.exists() {
        assert!(
            std::fs::read_dir(&spill_directory)
                .unwrap()
                .next()
                .is_none()
        );
    }
    serde_json::json!({"count": count, "file_chunks": file_chunks,
        "memory_limit": memory_limit, "seconds": elapsed.as_secs_f64(),
        "spill_files": metrics.files_opened, "spill_peak_bytes": metrics.peak_bytes,
        "logical_removed": 5, "payloads_removed": 5, "chunks_removed": garbage_chunks,
        "correctness": "exact preview and sweep; all live reads; shared edges; manifest shape and elision; unchanged preview revision; spill cleanup"})
}

#[tokio::test]
async fn collection_inventories_match_across_spill_and_frontier_boundaries() {
    for memory_limit in [17, 257, 258, 259, 257 * 17 + 128] {
        inventory_case(257, Repeated(2), memory_limit).await;
    }
}

#[tokio::test]
async fn collection_marks_large_manifests_across_frontiers() {
    for chunks in [255, 256, 257, 4096] {
        inventory_case(2, Distinct(chunks), 17).await;
        inventory_case(2, Repeated(chunks), 2).await;
    }
    inventory_case(257, Shared, 17).await;
}

enum Retention {
    RootAndPin,
    PinOnly,
}

struct PinnedPayload {
    retention: Retention,
    payload: BlobId,
    bytes: Vec<u8>,
}

#[tokio::test]
async fn pinned_payloads_keep_chunks_across_spill_and_page_boundaries() {
    use crate::metadata::{DataPin, DataPinLease, PinResource, PinScope};

    let temporary = tempfile::tempdir().unwrap();
    let repository = Repository::new(
        ChunkedBlobStore::new(
            Arc::new(object_store::memory::InMemory::new()),
            object_store::path::Path::default(),
            1024,
        ),
        MemoryMetadataStore::new().unwrap(),
    );
    let mutation = repository.mutation_session().await.unwrap();
    let mut staged = Vec::new();
    let mut entries = Vec::new();
    let mut pinned = Vec::new();
    // Every third payload is also published; every fifth has one chunk and
    // no stored manifest. The rest are reachable only through the pin below.
    for index in 0..300 {
        let shape = match index {
            1 => Distinct(255),
            2 => Distinct(256),
            4 => Distinct(257),
            7 => Distinct(4096),
            8 => Repeated(4096),
            _ if index % 5 == 0 => Single,
            _ => Repeated(2),
        };
        let bytes = shape.bytes(index);
        let blob = mutation.stage_blob(&bytes).await.unwrap();
        let payload = blob.record().payload();
        let retention = if index % 3 == 0 {
            entries.push((
                PathComponent::try_from(format!("file-{index:08}").as_str()).unwrap(),
                Node::File {
                    digest: payload,
                    size: bytes.len() as u64,
                    executable: false,
                },
            ));
            staged.push(blob);
            Retention::RootAndPin
        } else {
            Retention::PinOnly
        };
        pinned.push(PinnedPayload {
            retention,
            payload,
            bytes,
        });
    }
    let directory = mutation
        .stage_directory(&Directory::try_from_iter(entries).unwrap())
        .await
        .unwrap();
    let root = directory.record().key().clone();
    staged.push(directory);
    let orphan = mutation
        .stage_blob(&Repeated(2).bytes(1000))
        .await
        .unwrap()
        .record()
        .payload();
    // Unpublished payloads pinned only through their chunks: each manifest is
    // stale, but every chunk stays live while the pin holds. More than one
    // frontier of chunk pins crosses the pin inventory's batch boundary.
    let mut chunk_pinned = Vec::new();
    for index in 0..CLOSURE_FRONTIER + 4 {
        chunk_pinned.push(
            mutation
                .stage_blob(&Repeated(2).bytes(2000 + index))
                .await
                .unwrap()
                .record()
                .payload(),
        );
    }
    mutation
        .publish_rooted(staged, RootName::try_from("live").unwrap(), root)
        .await
        .unwrap();
    drop(mutation);
    crate::flush_repository_leases().await.unwrap();
    let repository = repository
        .with_fs_coordination(temporary.path())
        .with_spill_limits(SpillLimits {
            max_memory_objects: 17,
            ..SpillLimits::default()
        });
    let orphan_chunks: BTreeSet<_> = repository
        .payloads()
        .chunks(&orphan)
        .await
        .unwrap()
        .unwrap()
        .into_iter()
        .map(|chunk| chunk.digest)
        .collect();
    let before_chunks: BTreeSet<_> = repository
        .payloads()
        .list_chunks()
        .try_collect()
        .await
        .unwrap();
    let mut pinned_chunks = BTreeSet::new();
    for payload in &chunk_pinned {
        let chunks = repository
            .payloads()
            .chunks(payload)
            .await
            .unwrap()
            .unwrap();
        assert!(chunks.len() >= 2);
        pinned_chunks.extend(chunks.into_iter().map(|chunk| chunk.digest));
    }
    assert!(pinned_chunks.len() > CLOSURE_FRONTIER);
    assert!(pinned_chunks.is_disjoint(&orphan_chunks));
    // Absent pins precede no physical data and must be tolerated.
    let resources: BTreeSet<_> = pinned
        .iter()
        .map(|pin| PinResource::Blob(pin.payload))
        .chain((0..3u8).map(|index| PinResource::Blob(BlobId::new(Digest::hash(&[b'p', index])))))
        .chain(pinned_chunks.iter().copied().map(PinResource::Chunk))
        .collect();
    assert!(resources.len() > 2 * CLOSURE_FRONTIER);
    let ledger = repository.metadata().pin_store().await.unwrap();
    let pin = DataPinLease::acquire(
        ledger,
        DataPin {
            scope: PinScope::Staging,
            catalog: None,
            resources,
        },
    )
    .await
    .unwrap();
    // Sweep re-checks pins before deleting, so only the plan's own preview
    // shows whether every pinned chunk and payload was classified live.
    let plan = repository
        .collection_plan(
            repository.coordination.clone().lock_owned().await,
            repository.exclusive_fs().await.unwrap(),
            true,
        )
        .await
        .unwrap();
    assert_eq!(plan.preview.payload_blobs, 1 + chunk_pinned.len());
    assert_eq!(plan.preview.chunks, orphan_chunks.len());
    plan.logical.protection.collector.finish().await.unwrap();
    drop(plan);
    crate::flush_repository_leases().await.unwrap();
    let outcome = repository.collect().await.unwrap();
    assert_eq!(outcome.removed.payload_blobs, 1 + chunk_pinned.len());
    assert_eq!(outcome.removed.chunks, orphan_chunks.len());
    assert!(!repository.payloads().has(&orphan).await.unwrap());
    let manifests: BTreeSet<_> = repository
        .payloads()
        .list_blobs()
        .try_collect()
        .await
        .unwrap();
    assert!(
        chunk_pinned
            .iter()
            .all(|payload| !manifests.contains(payload))
    );
    for PinnedPayload { payload, bytes, .. } in &pinned {
        assert_eq!(
            &repository
                .payloads()
                .read_to_vec(payload)
                .await
                .unwrap()
                .unwrap(),
            bytes
        );
    }
    assert_eq!(
        repository
            .payloads()
            .list_chunks()
            .try_collect::<BTreeSet<_>>()
            .await
            .unwrap(),
        &before_chunks - &orphan_chunks
    );
    drop(pin);
    crate::flush_repository_leases().await.unwrap();
    repository.collect().await.unwrap();
    let remaining: BTreeSet<_> = repository
        .payloads()
        .list_chunks()
        .try_collect()
        .await
        .unwrap();
    assert!(remaining.is_disjoint(&pinned_chunks));
    for PinnedPayload {
        retention,
        payload,
        bytes,
    } in pinned
    {
        match retention {
            Retention::RootAndPin => assert_eq!(
                repository
                    .payloads()
                    .read_to_vec(&payload)
                    .await
                    .unwrap()
                    .unwrap(),
                bytes
            ),
            Retention::PinOnly => assert!(!repository.payloads().has(&payload).await.unwrap()),
        }
    }
    let spill = temporary.path().join(crate::spill::SPILL_DIRECTORY);
    assert!(!spill.exists() || std::fs::read_dir(&spill).unwrap().next().is_none());
}

#[tokio::test]
#[ignore = "run through benchmark collection-inventory"]
async fn benchmark_collection_inventory() {
    let count: usize = std::env::var("CASITA_COLLECTION_INVENTORY_COUNT")
        .unwrap()
        .parse()
        .unwrap();
    let memory_limit = std::env::var("CASITA_COLLECTION_INVENTORY_MEMORY")
        .unwrap()
        .parse()
        .unwrap();
    let shape = std::env::var("CASITA_COLLECTION_INVENTORY_SHAPE").unwrap();
    let chunks: usize = std::env::var("CASITA_COLLECTION_INVENTORY_CHUNKS")
        .unwrap()
        .parse()
        .unwrap();
    let layout = match (shape.as_str(), chunks) {
        ("repeated", 2) => Repeated(2),
        ("distinct", 2) => Distinct(2),
        ("shared", 2) if count >= 3 => Shared,
        ("large", 3..) if count == 2 => Distinct(chunks),
        _ => panic!("invalid collection inventory fixture"),
    };
    let mut sample = inventory_case(count, layout, memory_limit).await;
    sample["shape"] = shape.into();
    sample["manifest_chunks"] = chunks.into();
    println!("collection_inventory_sample {sample}");
}
