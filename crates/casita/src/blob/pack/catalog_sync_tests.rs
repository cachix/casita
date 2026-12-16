//! Deterministic catalog installation and candidate-lifetime regressions.

use super::tests::chunk;
use super::*;
use crate::{PackOptions, TursoMetadataStore};
use object_store::memory::InMemory;
use std::time::Duration;

#[tokio::test]
#[ignore = "performance corpus; benchmark run catalog-synchronization"]
async fn benchmark_catalog_synchronization() {
    let iterations: usize = std::env::var("CASITA_STATE_BENCH_ITERATIONS")
        .unwrap_or_else(|_| "100".into())
        .parse()
        .unwrap();
    let entries: usize = std::env::var("CASITA_LOGICAL_STATE_BENCH_ENTRIES")
        .unwrap_or_else(|_| "65536".into())
        .parse()
        .unwrap();
    assert!(iterations > 0 && entries > 0);
    for count in BTreeSet::from([16, entries]) {
        for kind in [
            "materialized",
            "sharded",
            "sharded_legacy_run",
            "sharded_queryable_run",
        ] {
            let sharded = kind != "materialized";
            let deferred = kind.ends_with("_run");
            let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let base = Path::from("catalog-synchronization-benchmark");
            let mut index = Index {
                manifests_complete: true,
                ..Index::default()
            };
            for ordinal in 0..count {
                index
                    .manifests
                    .insert(BlobId::new(blake3::hash(&ordinal.to_le_bytes()).into()));
            }
            let catalog_base = if sharded {
                let encoded = encode_index_shards(&index, 4).unwrap();
                for (digest, bytes) in encoded.objects {
                    put_object(
                        &objects,
                        &sharded_path(&base, INDEXES_KIND, &digest),
                        bytes,
                        true,
                    )
                    .await
                    .unwrap();
                }
                put_object(
                    &objects,
                    &sharded_path(&base, INDEXES_KIND, &encoded.map_digest),
                    encoded.map,
                    true,
                )
                .await
                .unwrap();
                CatalogBase::Sharded {
                    root: encoded.map_digest,
                    shard_bits: 4,
                }
            } else {
                CatalogBase::Inline(
                    encode_index_checkpoint(&index, Digest::hash(b"sync benchmark")).unwrap(),
                )
            };
            let run_manifest = BlobId::new(Digest::hash(b"deferred benchmark manifest"));
            let runs = if deferred {
                let mut overlay = Index {
                    manifests_complete: true,
                    ..Index::default()
                };
                overlay.manifests.insert(run_manifest);
                let mut mutations = IndexMutations::default();
                mutations.record_manifest_add(run_manifest);
                let bytes = encode_catalog_run(&CatalogRun {
                    first_generation: 2,
                    last_generation: 2,
                    delta: encode_index_mutations(&overlay, &mutations).unwrap(),
                })
                .unwrap();
                let digest = Digest::from(blake3::hash(&bytes));
                put_object(
                    &objects,
                    &sharded_path(&base, INDEXES_KIND, &digest),
                    bytes.clone(),
                    true,
                )
                .await
                .unwrap();
                BTreeMap::from([(
                    0,
                    CatalogRunRef {
                        digest,
                        first_generation: 2,
                        last_generation: 2,
                        encoded_bytes: bytes.len() as u64,
                        query: (kind == "sharded_queryable_run")
                            .then(|| catalog_run_query_ref(&bytes).unwrap()),
                    },
                )])
            } else {
                BTreeMap::new()
            };
            let catalogs = [2, 3].map(|generation| {
                encode_delta_catalog(&DeltaCatalog {
                    sidecars: None,
                    generation,
                    base: catalog_base.clone(),
                    runs: runs.clone(),
                    deltas: if deferred && generation == 3 {
                        vec![encode_index_mutations(&index, &IndexMutations::default()).unwrap()]
                    } else {
                        Vec::new()
                    },
                })
                .unwrap()
            });
            for changes in [0, 1, 64] {
                let writer = PackedChunks::open_with_state_catalog(
                    objects.clone(),
                    base.clone(),
                    u64::MAX,
                    0,
                    &catalogs[0],
                )
                .await
                .unwrap();
                let added = (0..changes)
                    .map(|ordinal| {
                        BlobId::new(Digest::hash(format!("local manifest {ordinal}").as_bytes()))
                    })
                    .collect::<Vec<_>>();
                for manifest in &added {
                    writer.register_manifest(*manifest);
                }
                let mut expected = index
                    .manifests
                    .sorted_ids()
                    .into_iter()
                    .collect::<BTreeSet<_>>();
                expected.extend(added);
                if deferred {
                    expected.insert(run_manifest);
                    assert!(!writer.lazy_catalog.read().unwrap().run_refs.is_empty());
                }
                let mut materialize_nanos = 0_u128;
                let mut changed_nanos = 0_u128;
                let mut unchanged_nanos = 0_u128;
                writer.reset_read_stats();
                // Alternate the ordering of the no-op and changing-root samples.
                for iteration in 0..iterations {
                    let current = &catalogs[iteration % 2];
                    let next = &catalogs[(iteration + 1) % 2];
                    if iteration % 2 == 0 {
                        let start = Instant::now();
                        writer
                            .synchronize_catalog(CommittedCatalog::next_test_snapshot(current))
                            .await
                            .unwrap();
                        unchanged_nanos += start.elapsed().as_nanos();
                    }
                    let start = Instant::now();
                    writer
                        .synchronize_catalog(CommittedCatalog::next_test_snapshot(next))
                        .await
                        .unwrap();
                    changed_nanos += start.elapsed().as_nanos();
                    if deferred {
                        assert!(!writer.lazy_catalog.read().unwrap().run_refs.is_empty());
                        let start = Instant::now();
                        let visible = writer
                            .list_manifests()
                            .try_collect::<BTreeSet<_>>()
                            .await
                            .unwrap();
                        materialize_nanos += start.elapsed().as_nanos();
                        assert_eq!(visible, expected);
                        assert!(writer.lazy_catalog.read().unwrap().run_refs.is_empty());
                    }
                    if iteration % 2 != 0 {
                        let start = Instant::now();
                        writer
                            .synchronize_catalog(CommittedCatalog::next_test_snapshot(next))
                            .await
                            .unwrap();
                        unchanged_nanos += start.elapsed().as_nanos();
                    }
                }
                let stats = writer.read_stats();
                assert_eq!(
                    writer
                        .list_manifests()
                        .try_collect::<BTreeSet<_>>()
                        .await
                        .unwrap(),
                    expected
                );
                let candidate = writer.prepare_catalog().await.unwrap();
                if changes == 0 {
                    assert!(candidate.catalog().is_none());
                }
                let catalog = candidate
                    .catalog()
                    .map(|catalog| catalog.to_vec())
                    .unwrap_or_else(|| catalogs[iterations % 2].to_vec());
                candidate.commit().unwrap();
                let reader = PackedChunks::open_with_state_catalog(
                    objects.clone(),
                    base.clone(),
                    u64::MAX,
                    0,
                    &catalog,
                )
                .await
                .unwrap();
                assert_eq!(
                    reader
                        .list_manifests()
                        .try_collect::<BTreeSet<_>>()
                        .await
                        .unwrap(),
                    expected
                );
                let label = format!("{kind}_entries{count}_pending{changes}");
                if deferred {
                    println!("{label}_materialize_nanos {materialize_nanos}");
                }
                println!("{label}_changed_nanos {changed_nanos}");
                println!("{label}_unchanged_nanos {unchanged_nanos}");
                println!("{label}_index_requests {}", stats.index_requests);
                println!("{label}_index_bytes {}", stats.index_bytes);
            }
        }
    }
    println!("iterations {iterations}");
}

async fn seed_catalog(
    objects: &Arc<dyn ObjectStore>,
    base: &Path,
    sharded: bool,
    manifest: BlobId,
) -> Vec<u8> {
    let seed = PackedChunks::open_with_state_catalog(
        objects.clone(),
        base.clone(),
        u64::MAX,
        0,
        &PackedChunks::empty_state_catalog().unwrap(),
    )
    .await
    .unwrap();
    seed.register_manifest(manifest);
    let (meta, bytes) = chunk(b"seed payload");
    seed.put(meta, bytes).await.unwrap();
    let candidate = seed.prepare_catalog().await.unwrap();
    let catalog = candidate.catalog().unwrap().to_vec();
    candidate.commit().unwrap();
    if !sharded {
        return catalog;
    }
    let index = seed.index.read().unwrap().clone();
    sharded_fixture(objects, base, &index).await
}

async fn sharded_fixture(objects: &Arc<dyn ObjectStore>, base: &Path, index: &Index) -> Vec<u8> {
    let encoded = encode_index_shards(index, 2).unwrap();
    for (digest, bytes) in encoded.objects {
        put_object(
            objects,
            &sharded_path(base, INDEXES_KIND, &digest),
            bytes,
            true,
        )
        .await
        .unwrap();
    }
    put_object(
        objects,
        &sharded_path(base, INDEXES_KIND, &encoded.map_digest),
        encoded.map,
        true,
    )
    .await
    .unwrap();
    encode_delta_catalog(&DeltaCatalog {
        sidecars: None,
        generation: 1,
        base: CatalogBase::Sharded {
            root: encoded.map_digest,
            shard_bits: 2,
        },
        runs: BTreeMap::new(),
        deltas: Vec::new(),
    })
    .unwrap()
    .to_vec()
}

#[tokio::test]
async fn catalog_installation_shares_inline_checkpoints() {
    use crate::{BlobStore, ChunkedBlobStore};

    fn assert_shared(packed: &PackedChunks, catalog: &Catalog) {
        let witness = packed.index_catalog.lock().unwrap();
        let CatalogBase::Inline(checkpoint) = &witness.root.as_ref().unwrap().base else {
            panic!("expected an inline checkpoint");
        };
        assert!(!checkpoint.is_empty());
        assert!(
            catalog
                .as_bytes()
                .as_ptr_range()
                .contains(&checkpoint.as_ptr())
        );
        assert_eq!(
            witness.pointer_digest,
            Some(blake3::hash(catalog.as_bytes()).into())
        );
    }

    let initial = PackedChunks::empty_catalog().unwrap();
    let store = ChunkedBlobStore::packed_with_catalog(
        Arc::new(InMemory::new()),
        Path::from("shared-checkpoints"),
        1024,
        PackOptions {
            target_size: u64::MAX,
            cache_capacity: 0,
        },
        initial.as_catalog_ref(),
    )
    .await
    .unwrap();
    let packed = store.benchmark_packed();
    assert_shared(&packed, &initial);

    let mut root = decode_delta_catalog(initial.as_bytes()).unwrap();
    root.generation += 1;
    let next = Catalog::from(encode_delta_catalog(&root).unwrap());
    store
        .publication()
        .synchronize_catalog(CommittedCatalog {
            catalog: next.as_catalog_ref(),
            metadata_generation: 2,
        })
        .await
        .unwrap();
    assert_shared(&packed, &next);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_sync_installs_index_and_overlay_together() {
    for sharded in [false, true] {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let base = Path::from("catalog-install-interleaving");
        let removed = BlobId::new(blake3::hash(b"removed manifest").into());
        let added = BlobId::new(blake3::hash(b"added manifest").into());
        let catalog = seed_catalog(&objects, &base, sharded, removed).await;
        let writer = PackedChunks::open_with_state_catalog(
            objects.clone(),
            base.clone(),
            u64::MAX,
            0,
            &PackedChunks::empty_state_catalog().unwrap(),
        )
        .await
        .unwrap();
        let (meta, bytes) = chunk(b"pack installed beside manifest changes");
        let (start, started) = std::sync::mpsc::channel();
        let (done, finished) = std::sync::mpsc::channel();
        *writer.sync_install_hook.lock().unwrap() = Some(Box::new(move |packed| {
            // In the broken implementation the index lock is already released:
            // force the mutation to finish before the overlay is overwritten.
            // With coherent installation the writer must run after both stores.
            let installation_locked = packed.index.try_write().is_err();
            start.send(()).unwrap();
            if !installation_locked {
                finished.recv_timeout(Duration::from_secs(10)).unwrap();
            }
        }));
        let mutation = std::thread::spawn({
            let writer = writer.clone();
            let runtime = tokio::runtime::Handle::current();
            let meta = meta.clone();
            let bytes = bytes.clone();
            move || {
                started.recv_timeout(Duration::from_secs(10)).unwrap();
                writer.unregister_manifest(removed);
                writer.register_manifest(added);
                runtime.block_on(async {
                    writer.put(meta, bytes).await.unwrap();
                    writer.flush().await.unwrap();
                });
                let _ = done.send(());
            }
        });
        tokio::time::timeout(
            Duration::from_secs(20),
            writer.synchronize_catalog(CommittedCatalog::next_test_snapshot(&catalog)),
        )
        .await
        .unwrap()
        .unwrap();
        mutation.join().unwrap();
        let manifests = writer
            .list_manifests()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(manifests, vec![added], "sharded={sharded}");
        assert_eq!(writer.get(&meta.digest).await.unwrap(), Some(bytes.clone()));
        let candidate = writer.prepare_catalog().await.unwrap();
        let merged = candidate.catalog().unwrap().to_vec();
        candidate.commit().unwrap();
        let reader = PackedChunks::open_with_state_catalog(objects, base, u64::MAX, 0, &merged)
            .await
            .unwrap();
        assert_eq!(
            reader
                .list_manifests()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
            vec![added]
        );
        assert_eq!(reader.get(&meta.digest).await.unwrap(), Some(bytes));
    }
}

#[tokio::test]
async fn catalog_sync_preserves_owned_candidate_and_later_changes() {
    for sharded in [false, true] {
        for outcome in ["commit", "abort", "drop"] {
            let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let base = Path::from("catalog-candidate-lifetime");
            let removed = BlobId::new(blake3::hash(b"seed manifest").into());
            let transient = BlobId::new(blake3::hash(b"prepared then removed").into());
            let remote_manifest = BlobId::new(blake3::hash(b"remote manifest").into());
            let seed = seed_catalog(&objects, &base, sharded, removed).await;
            let local = PackedChunks::open_with_state_catalog(
                objects.clone(),
                base.clone(),
                u64::MAX,
                0,
                &seed,
            )
            .await
            .unwrap();
            let (first, first_bytes) = chunk(b"prepared local chunk");
            local.put(first.clone(), first_bytes.clone()).await.unwrap();
            local.unregister_manifest(removed);
            local.register_manifest(transient);
            let candidate = local.prepare_catalog().await.unwrap();
            assert_eq!(candidate.parent, Some(blake3::hash(&seed).into()));
            assert!(candidate.catalog().is_some());
            let (later, later_bytes) = chunk(b"later local chunk");
            local.put(later.clone(), later_bytes.clone()).await.unwrap();
            local.flush().await.unwrap();
            local.register_manifest(removed);
            local.unregister_manifest(transient);
            // A successful CAS must be visible to a subsequent successful
            // publisher, even when the local completion callback is delayed.
            let remote = PackedChunks::open_with_state_catalog(
                objects.clone(),
                base.clone(),
                u64::MAX,
                0,
                if outcome == "commit" {
                    candidate.catalog().unwrap().as_bytes()
                } else {
                    &seed
                },
            )
            .await
            .unwrap();
            let (other, other_bytes) = chunk(b"independently committed chunk");
            remote
                .put(other.clone(), other_bytes.clone())
                .await
                .unwrap();
            remote.register_manifest(remote_manifest);
            let other_candidate = remote.prepare_catalog().await.unwrap();
            let catalog = other_candidate.catalog().unwrap().to_vec();
            other_candidate.commit().unwrap();
            local
                .synchronize_catalog(CommittedCatalog::next_test_snapshot(&catalog))
                .await
                .unwrap();
            assert_eq!(
                local
                    .list_manifests()
                    .try_collect::<BTreeSet<_>>()
                    .await
                    .unwrap(),
                BTreeSet::from([removed, remote_manifest])
            );
            // All three sources must be readable while the candidate is owned.
            for (meta, bytes) in [
                (&first, &first_bytes),
                (&later, &later_bytes),
                (&other, &other_bytes),
            ] {
                assert_eq!(
                    local.get(&meta.digest).await.unwrap().as_ref(),
                    Some(bytes),
                    "{outcome}, sharded={sharded}"
                );
            }
            match outcome {
                "commit" => candidate.commit().unwrap(),
                "abort" => candidate.abort().unwrap(),
                _ => drop(candidate),
            }
            let expected = BTreeSet::from([removed, remote_manifest]);
            assert_eq!(
                local
                    .list_manifests()
                    .try_collect::<BTreeSet<_>>()
                    .await
                    .unwrap(),
                expected
            );
            for (meta, bytes) in [
                (&first, &first_bytes),
                (&later, &later_bytes),
                (&other, &other_bytes),
            ] {
                assert_eq!(local.get(&meta.digest).await.unwrap().as_ref(), Some(bytes));
            }
            let retry = local.prepare_catalog().await.unwrap();
            let merged = retry.catalog().unwrap().to_vec();
            retry.commit().unwrap();
            let reader = PackedChunks::open_with_state_catalog(objects, base, u64::MAX, 0, &merged)
                .await
                .unwrap();
            assert_eq!(
                reader
                    .list_manifests()
                    .try_collect::<BTreeSet<_>>()
                    .await
                    .unwrap(),
                expected
            );
            for (meta, bytes) in [
                (first, first_bytes),
                (later, later_bytes),
                (other, other_bytes),
            ] {
                assert_eq!(reader.get(&meta.digest).await.unwrap(), Some(bytes));
            }
            // Synchronizing the same catalog must not create new work.
            local
                .synchronize_catalog(CommittedCatalog::next_test_snapshot(&merged))
                .await
                .unwrap();
            assert!(local.prepare_catalog().await.unwrap().catalog().is_none());
        }
    }
}

#[tokio::test]
async fn catalog_sync_preserves_pack_removals() {
    for sharded in [false, true] {
        for prepared in [false, true] {
            let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let base = Path::from("catalog-sync-pack-removal");
            let manifest = BlobId::new(blake3::hash(b"seed manifest").into());
            let seed = seed_catalog(&objects, &base, sharded, manifest).await;
            let local = PackedChunks::open_with_state_catalog(
                objects.clone(),
                base.clone(),
                u64::MAX,
                0,
                &seed,
            )
            .await
            .unwrap();
            let remote = PackedChunks::open_with_state_catalog(
                objects.clone(),
                base.clone(),
                u64::MAX,
                0,
                &seed,
            )
            .await
            .unwrap();
            let (removed, _) = chunk(b"seed payload");
            local.delete_many(&[removed.digest]).await.unwrap();
            local.finish_deletions(true).await.unwrap();
            let candidate = if prepared {
                Some(local.prepare_catalog().await.unwrap())
            } else {
                None
            };
            let (other, bytes) = chunk(b"remote survives local pack removal");
            remote.put(other.clone(), bytes.clone()).await.unwrap();
            let publication = remote.prepare_catalog().await.unwrap();
            let catalog = publication.catalog().unwrap().to_vec();
            publication.commit().unwrap();
            local
                .synchronize_catalog(CommittedCatalog::next_test_snapshot(&catalog))
                .await
                .unwrap();
            assert_eq!(local.get(&removed.digest).await.unwrap(), None);
            assert_eq!(local.get(&other.digest).await.unwrap(), Some(bytes.clone()));
            drop(candidate);
            let retry = local.prepare_catalog().await.unwrap();
            let merged = retry.catalog().unwrap().to_vec();
            retry.commit().unwrap();
            let reader = PackedChunks::open_with_state_catalog(objects, base, u64::MAX, 0, &merged)
                .await
                .unwrap();
            assert_eq!(reader.get(&removed.digest).await.unwrap(), None);
            assert_eq!(reader.get(&other.digest).await.unwrap(), Some(bytes));
        }
    }
}

#[tokio::test]
async fn catalog_sync_invalidates_a_prepared_background_rebase() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let base = Path::from("sync-prepared-background-rebase");
    let manifest = BlobId::new(Digest::hash(b"base manifest"));
    let seed = seed_catalog(&objects, &base, true, manifest).await;
    let writer =
        PackedChunks::open_with_state_catalog(objects.clone(), base.clone(), u64::MAX, 0, &seed)
            .await
            .unwrap();
    writer.set_catalog_rebase_run_bytes_for_test(1);
    let (first, bytes) = chunk(b"local chunk triggering rebase");
    writer.put(first.clone(), bytes.clone()).await.unwrap();
    let candidate = writer.prepare_catalog().await.unwrap();
    candidate.commit().unwrap();
    let mut maintenance = writer.take_catalog_maintenance().unwrap();
    maintenance.run().await.unwrap();
    let rebase = writer.prepare_catalog().await.unwrap();
    assert!(rebase.catalog().is_some());
    let remote = PackedChunks::open_with_state_catalog(
        objects.clone(),
        base.clone(),
        u64::MAX,
        0,
        rebase.catalog().unwrap().as_bytes(),
    )
    .await
    .unwrap();
    let (other, other_bytes) = chunk(b"remote chunk newer than ready rebase");
    remote
        .put(other.clone(), other_bytes.clone())
        .await
        .unwrap();
    let advance = remote.prepare_catalog().await.unwrap();
    let catalog = advance.catalog().unwrap().to_vec();
    advance.commit().unwrap();
    writer
        .synchronize_catalog(CommittedCatalog::next_test_snapshot(&catalog))
        .await
        .unwrap();
    rebase.commit().unwrap();
    drop(maintenance);
    assert_eq!(
        writer.get(&first.digest).await.unwrap(),
        Some(bytes.clone())
    );
    assert_eq!(
        writer.get(&other.digest).await.unwrap(),
        Some(other_bytes.clone())
    );
    let merged = writer.prepare_catalog().await.unwrap();
    assert!(merged.catalog().is_none(), "committed rebase was requeued");
    merged.commit().unwrap();
    let reader = PackedChunks::open_with_state_catalog(objects, base, u64::MAX, 0, &catalog)
        .await
        .unwrap();
    assert_eq!(reader.get(&first.digest).await.unwrap(), Some(bytes));
    assert_eq!(reader.get(&other.digest).await.unwrap(), Some(other_bytes));
}

async fn assert_read_uses_one_catalog(operation: &'static str) {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let base = Path::from("catalog-sync-read-view");
    let manifest = BlobId::new(Digest::hash(b"manifest"));
    let tombstone = Digest::hash(b"retained tombstone record");
    let (lazy, eager) = if operation == "tombstone" {
        let seed = seed_catalog(&objects, &base, false, manifest).await;
        let store = PackedChunks::open_with_state_catalog(
            objects.clone(),
            base.clone(),
            u64::MAX,
            0,
            &seed,
        )
        .await
        .unwrap();
        let mut index = store.index.read().unwrap().clone();
        let pack = *index.packs.keys().next().unwrap();
        let (meta, _) = chunk(b"seed payload");
        index.tombstoned.insert(pack, HashSet::from([meta.digest]));
        index
            .tombstone_records
            .insert(pack, HashSet::from([tombstone]));
        index.rebuild_chunks();
        let eager = encode_delta_catalog(&DeltaCatalog {
            sidecars: None,
            generation: 1,
            base: CatalogBase::Inline(
                encode_index_checkpoint(&index, Digest::hash(b"tombstone fixture")).unwrap(),
            ),
            runs: BTreeMap::new(),
            deltas: Vec::new(),
        })
        .unwrap()
        .to_vec();
        (sharded_fixture(&objects, &base, &index).await, eager)
    } else {
        (
            seed_catalog(&objects, &base, true, manifest).await,
            seed_catalog(&objects, &base, false, manifest).await,
        )
    };
    let (before, after) = if operation == "chunks" {
        (&eager, &lazy)
    } else {
        (&lazy, &eager)
    };
    let eager_reader =
        PackedChunks::open_with_state_catalog(objects.clone(), base.clone(), u64::MAX, 0, &eager)
            .await
            .unwrap();
    let (meta, bytes) = chunk(b"seed payload");
    let pack = *eager_reader
        .index
        .read()
        .unwrap()
        .packs
        .keys()
        .next()
        .unwrap();
    let writer = PackedChunks::open_with_state_catalog(objects, base, u64::MAX, 0, before)
        .await
        .unwrap();
    if operation != "tombstone" {
        assert_eq!(writer.get(&meta.digest).await.unwrap(), Some(bytes.clone()));
    }
    // This single-threaded test has no competing index owner: the capture
    // itself must keep the writer excluded until lazy state is selected.
    let capture_checked = Arc::new(AtomicBool::new(false));
    *writer.catalog_capture_hook.lock().unwrap() = Some(Box::new({
        let capture_checked = capture_checked.clone();
        move |packed| {
            assert!(
                packed.index.try_write().is_err(),
                "index guard was released before selecting lazy catalog state"
            );
            capture_checked.store(true, Ordering::SeqCst);
        }
    }));
    let (reached_tx, reached) = tokio::sync::oneshot::channel();
    let (resume, resume_rx) = tokio::sync::oneshot::channel();
    *writer.catalog_read_hook.lock().unwrap() = Some(FlushHandoffHook {
        reached: reached_tx,
        resume: resume_rx,
    });
    let read = tokio::spawn({
        let writer = writer.clone();
        async move {
            match operation {
                "chunk" => writer.get(&meta.digest).await.unwrap() == Some(bytes),
                "chunks" => {
                    writer.list().try_collect::<Vec<_>>().await.unwrap() == vec![meta.digest]
                }
                "manifests" => {
                    writer
                        .list_manifests()
                        .try_collect::<Vec<_>>()
                        .await
                        .unwrap()
                        == vec![manifest]
                }
                "pack_member" => writer.catalog_contains_pack(pack).await.unwrap(),
                "manifest_member" => writer.catalog_contains_manifest(manifest).await.unwrap(),
                "tombstone" => writer
                    .catalog_references_retirement(
                        &sharded_path(&writer.base, TOMBSTONES_KIND, &tombstone),
                        &mut None,
                    )
                    .await
                    .unwrap(),
                _ => unreachable!(),
            }
        }
    });
    tokio::time::timeout(Duration::from_secs(10), reached)
        .await
        .unwrap()
        .unwrap();
    assert!(capture_checked.load(Ordering::SeqCst));
    writer
        .synchronize_catalog(CommittedCatalog::next_test_snapshot(after))
        .await
        .unwrap();
    resume.send(()).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(10), read)
            .await
            .unwrap()
            .unwrap(),
        "{operation} mixed two catalog views"
    );
}

#[tokio::test]
async fn catalog_sync_read_uses_one_catalog_view() {
    assert_read_uses_one_catalog("chunk").await;
}
#[tokio::test]
async fn catalog_sync_chunk_listing_uses_one_catalog_view() {
    assert_read_uses_one_catalog("chunks").await;
}
#[tokio::test]
async fn catalog_sync_manifest_listing_uses_one_catalog_view() {
    assert_read_uses_one_catalog("manifests").await;
}
#[tokio::test]
async fn catalog_sync_pack_membership_uses_one_catalog_view() {
    assert_read_uses_one_catalog("pack_member").await;
}
#[tokio::test]
async fn catalog_sync_manifest_membership_uses_one_catalog_view() {
    assert_read_uses_one_catalog("manifest_member").await;
}

#[tokio::test]
async fn catalog_sync_does_not_install_stale_pack_hydration() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let base = Path::from("catalog-sync-hydration");
    let manifest = BlobId::new(Digest::hash(b"manifest"));
    let lazy = seed_catalog(&objects, &base, true, manifest).await;
    let writer = PackedChunks::open_with_state_catalog(objects, base, u64::MAX, 0, &lazy)
        .await
        .unwrap();
    let (meta, _) = chunk(b"seed payload");
    let pack = writer.location(&meta.digest).await.unwrap().unwrap().pack;
    let (reached_tx, reached) = tokio::sync::oneshot::channel();
    let (resume, resume_rx) = tokio::sync::oneshot::channel();
    *writer.catalog_read_hook.lock().unwrap() = Some(FlushHandoffHook {
        reached: reached_tx,
        resume: resume_rx,
    });
    let hydrate = tokio::spawn({
        let writer = writer.clone();
        async move {
            writer.ensure_pack_loaded(pack).await.unwrap();
        }
    });
    tokio::time::timeout(Duration::from_secs(10), reached)
        .await
        .unwrap()
        .unwrap();
    writer
        .synchronize_catalog(CommittedCatalog::next_test_snapshot(
            &PackedChunks::empty_state_catalog().unwrap(),
        ))
        .await
        .unwrap();
    resume.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), hydrate)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        writer.get(&meta.digest).await.unwrap(),
        None,
        "hydration reintroduced a pack from the previous catalog"
    );
}

#[tokio::test]
async fn catalog_sync_tombstone_membership_uses_one_catalog_view() {
    assert_read_uses_one_catalog("tombstone").await;
}

#[tokio::test]
async fn catalog_sync_preserves_concurrent_flush_into_sharded_catalog() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let base = Path::from("sync-sharded-concurrent-flush");
    let incoming_manifest = BlobId::new(Digest::hash(b"incoming manifest"));
    let local_manifest = BlobId::new(Digest::hash(b"local manifest"));
    let incoming = seed_catalog(&objects, &base, true, incoming_manifest).await;
    let writer = PackedChunks::open_with_state_catalog(
        objects.clone(),
        base.clone(),
        u64::MAX,
        0,
        &PackedChunks::empty_state_catalog().unwrap(),
    )
    .await
    .unwrap();
    let (reached_tx, reached) = tokio::sync::oneshot::channel();
    let (resume, resume_rx) = tokio::sync::oneshot::channel();
    *writer.sync_dirty_hook.lock().unwrap() = Some(FlushHandoffHook {
        reached: reached_tx,
        resume: resume_rx,
    });
    let sync = tokio::spawn({
        let writer = writer.clone();
        async move {
            writer
                .synchronize_catalog(CommittedCatalog::next_test_snapshot(&incoming))
                .await
                .unwrap();
        }
    });
    tokio::time::timeout(Duration::from_secs(10), reached)
        .await
        .unwrap()
        .unwrap();
    let (local, bytes) = chunk(b"local during sharded synchronization");
    writer.put(local.clone(), bytes.clone()).await.unwrap();
    writer.register_manifest(local_manifest);
    writer.flush().await.unwrap();
    assert_eq!(
        writer.get(&local.digest).await.unwrap(),
        Some(bytes.clone())
    );
    resume.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), sync)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        writer.get(&local.digest).await.unwrap(),
        Some(bytes.clone())
    );
    let candidate = writer.prepare_catalog().await.unwrap();
    let merged = candidate.catalog().unwrap().to_vec();
    candidate.commit().unwrap();
    let reader = PackedChunks::open_with_state_catalog(objects, base, u64::MAX, 0, &merged)
        .await
        .unwrap();
    for (meta, expected) in [(local, bytes), chunk(b"seed payload")] {
        assert_eq!(reader.get(&meta.digest).await.unwrap(), Some(expected));
    }
    assert_eq!(
        reader
            .list_manifests()
            .try_collect::<BTreeSet<_>>()
            .await
            .unwrap(),
        BTreeSet::from([incoming_manifest, local_manifest])
    );
}

#[tokio::test]
async fn catalog_sync_preserves_resolution_during_decode() {
    for commit in [false, true] {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let base = Path::from("sync-resolution-during-decode");
        let empty = PackedChunks::empty_state_catalog().unwrap();
        let local = PackedChunks::open_with_state_catalog(
            objects.clone(),
            base.clone(),
            u64::MAX,
            0,
            &empty,
        )
        .await
        .unwrap();
        let (first, bytes) = chunk(b"local candidate resolving during decode");
        local.put(first.clone(), bytes.clone()).await.unwrap();
        let candidate = local.prepare_catalog().await.unwrap();
        // A successful metadata commit may be followed by another writer's
        // publication before the local candidate's completion is delivered.
        let parent = if commit {
            candidate.catalog().unwrap().as_bytes()
        } else {
            &empty
        };
        let remote = PackedChunks::open_with_state_catalog(
            objects.clone(),
            base.clone(),
            u64::MAX,
            0,
            parent,
        )
        .await
        .unwrap();
        let (other, other_bytes) = chunk(b"remote while candidate resolves");
        remote
            .put(other.clone(), other_bytes.clone())
            .await
            .unwrap();
        let advance = remote.prepare_catalog().await.unwrap();
        let incoming = advance.catalog().unwrap().to_vec();
        advance.commit().unwrap();
        let (reached_tx, reached) = tokio::sync::oneshot::channel();
        let (resume, resume_rx) = tokio::sync::oneshot::channel();
        *local.sync_dirty_hook.lock().unwrap() = Some(FlushHandoffHook {
            reached: reached_tx,
            resume: resume_rx,
        });
        let sync = tokio::spawn({
            let local = local.clone();
            let incoming = incoming.clone();
            async move {
                local
                    .synchronize_catalog(CommittedCatalog::next_test_snapshot(&incoming))
                    .await
                    .unwrap();
            }
        });
        tokio::time::timeout(Duration::from_secs(10), reached)
            .await
            .unwrap()
            .unwrap();
        if commit {
            candidate.commit().unwrap();
        } else {
            candidate.abort().unwrap();
        }
        resume.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), sync)
            .await
            .unwrap()
            .unwrap();
        for (meta, expected) in [(&first, &bytes), (&other, &other_bytes)] {
            assert_eq!(
                local.get(&meta.digest).await.unwrap().as_ref(),
                Some(expected)
            );
        }
        let retry = local.prepare_catalog().await.unwrap();
        let merged = retry
            .catalog()
            .map(|catalog| catalog.to_vec())
            .unwrap_or(incoming);
        retry.commit().unwrap();
        let reader = PackedChunks::open_with_state_catalog(objects, base, u64::MAX, 0, &merged)
            .await
            .unwrap();
        for (meta, expected) in [(first, bytes), (other, other_bytes)] {
            assert_eq!(reader.get(&meta.digest).await.unwrap(), Some(expected));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_sync_readers_materialize_newly_selected_runs() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let base = Path::from("catalog-sync-deferred-runs");
    let manifest = BlobId::new(Digest::hash(b"run-only manifest"));
    let eager = seed_catalog(&objects, &base, false, manifest).await;
    let fixture =
        PackedChunks::open_with_state_catalog(objects.clone(), base.clone(), u64::MAX, 0, &eager)
            .await
            .unwrap();
    let (meta, bytes) = chunk(b"seed payload");
    let index = fixture.index.read().unwrap().clone();
    let pack = *index.packs.keys().next().unwrap();
    let empty = Index {
        manifests_complete: true,
        ..Index::default()
    };
    let sharded = sharded_fixture(&objects, &base, &empty).await;
    let mut root = decode_delta_catalog(&sharded).unwrap();
    let mut changes = IndexMutations::default();
    changes.record_pack(pack);
    changes.record_manifest_add(manifest);
    let run = CatalogRun {
        first_generation: 2,
        last_generation: 2,
        delta: encode_index_mutations(&index, &changes).unwrap(),
    };
    let encoded = encode_catalog_run(&run).unwrap();
    let digest = Digest::from(blake3::hash(&encoded));
    put_object(
        &objects,
        &sharded_path(&base, INDEXES_KIND, &digest),
        encoded.clone(),
        true,
    )
    .await
    .unwrap();
    root.generation = 2;
    root.runs.insert(
        0,
        CatalogRunRef {
            digest,
            first_generation: 2,
            last_generation: 2,
            encoded_bytes: encoded.len() as u64,
            query: None,
        },
    );
    let deferred = encode_delta_catalog(&root).unwrap();
    for operation in ["chunks", "manifests", "pack", "manifest", "hydrate"] {
        let writer = PackedChunks::open_with_state_catalog(
            objects.clone(),
            base.clone(),
            u64::MAX,
            0,
            &eager,
        )
        .await
        .unwrap();
        let (reached_tx, reached) = tokio::sync::oneshot::channel();
        let (resume, resume_rx) = tokio::sync::oneshot::channel();
        *writer.catalog_materialize_hook.lock().unwrap() = Some(FlushHandoffHook {
            reached: reached_tx,
            resume: resume_rx,
        });
        let read = tokio::spawn({
            let writer = writer.clone();
            let meta = meta.clone();
            async move {
                match operation {
                    "chunks" => assert_eq!(
                        writer.list().try_collect::<Vec<_>>().await.unwrap(),
                        vec![meta.digest]
                    ),
                    "manifests" => assert_eq!(
                        writer
                            .list_manifests()
                            .try_collect::<Vec<_>>()
                            .await
                            .unwrap(),
                        vec![manifest]
                    ),
                    "pack" => assert!(writer.catalog_contains_pack(pack).await.unwrap()),
                    "manifest" => {
                        assert!(writer.catalog_contains_manifest(manifest).await.unwrap())
                    }
                    "hydrate" => {
                        writer.ensure_pack_loaded(pack).await.unwrap();
                        assert!(writer.index.read().unwrap().packs.contains_key(&pack));
                    }
                    _ => unreachable!(),
                }
            }
        });
        tokio::time::timeout(Duration::from_secs(10), reached)
            .await
            .unwrap()
            .unwrap();
        writer
            .synchronize_catalog(CommittedCatalog::next_test_snapshot(&deferred))
            .await
            .unwrap();
        resume.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), read)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(writer.get(&meta.digest).await.unwrap(), Some(bytes.clone()));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_sync_retries_run_hydration_from_a_replaced_base() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let base = Path::from("catalog-sync-run-base");
    let from_run = BlobId::new(Digest::hash(b"same run across bases"));
    let from_base = BlobId::new(Digest::hash(b"new base manifest"));
    let mut index = Index {
        manifests_complete: true,
        ..Index::default()
    };
    let old = sharded_fixture(&objects, &base, &index).await;
    index.manifests.insert(from_base);
    let new = sharded_fixture(&objects, &base, &index).await;
    index.manifests.insert(from_run);
    let mut changes = IndexMutations::default();
    changes.record_manifest_add(from_run);
    let run = CatalogRun {
        first_generation: 2,
        last_generation: 2,
        delta: encode_index_mutations(&index, &changes).unwrap(),
    };
    let bytes = encode_catalog_run(&run).unwrap();
    let digest = Digest::from(blake3::hash(&bytes));
    put_object(
        &objects,
        &sharded_path(&base, INDEXES_KIND, &digest),
        bytes.clone(),
        true,
    )
    .await
    .unwrap();
    let catalogs = [old, new].map(|catalog| {
        let mut root = decode_delta_catalog(&catalog).unwrap();
        root.generation = 2;
        root.runs.insert(
            0,
            CatalogRunRef {
                digest,
                first_generation: 2,
                last_generation: 2,
                encoded_bytes: bytes.len() as u64,
                query: None,
            },
        );
        encode_delta_catalog(&root).unwrap()
    });
    let writer = PackedChunks::open_with_state_catalog(objects, base, u64::MAX, 0, &catalogs[0])
        .await
        .unwrap();
    let (reached_tx, reached) = tokio::sync::oneshot::channel();
    let (resume, resume_rx) = tokio::sync::oneshot::channel();
    *writer.catalog_read_hook.lock().unwrap() = Some(FlushHandoffHook {
        reached: reached_tx,
        resume: resume_rx,
    });
    let load = tokio::spawn({
        let writer = writer.clone();
        async move { writer.list_manifests().try_collect::<BTreeSet<_>>().await }
    });
    tokio::time::timeout(Duration::from_secs(10), reached)
        .await
        .unwrap()
        .unwrap();
    writer
        .synchronize_catalog(CommittedCatalog::next_test_snapshot(&catalogs[1]))
        .await
        .unwrap();
    resume.send(()).unwrap();
    let result = tokio::time::timeout(Duration::from_secs(10), load)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        result.expect("a replaced catalog must be retried"),
        BTreeSet::from([from_base, from_run])
    );
    assert_eq!(
        writer
            .list_manifests()
            .try_collect::<BTreeSet<_>>()
            .await
            .unwrap(),
        BTreeSet::from([from_base, from_run])
    );
}

#[tokio::test]
async fn catalog_sync_materialization_preserves_in_progress_preparation() {
    for outcome in ["commit", "abort", "cancel"] {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let base = Path::from("in-progress-preparation");
        let empty = Index {
            manifests_complete: true,
            ..Index::default()
        };
        let sharded = sharded_fixture(&objects, &base, &empty).await;
        let mut root = decode_delta_catalog(&sharded).unwrap();
        let run = CatalogRun {
            first_generation: 2,
            last_generation: 2,
            delta: encode_index_mutations(&empty, &IndexMutations::default()).unwrap(),
        };
        let encoded = encode_catalog_run(&run).unwrap();
        let digest = Digest::from(blake3::hash(&encoded));
        put_object(
            &objects,
            &sharded_path(&base, INDEXES_KIND, &digest),
            encoded.clone(),
            true,
        )
        .await
        .unwrap();
        root.generation = 2;
        root.runs.insert(
            0,
            CatalogRunRef {
                digest,
                first_generation: 2,
                last_generation: 2,
                encoded_bytes: encoded.len() as u64,
                query: Some(catalog_run_query_ref(&encoded).unwrap()),
            },
        );
        let catalog = encode_delta_catalog(&root).unwrap();
        let writer = PackedChunks::open_with_state_catalog(
            objects.clone(),
            base.clone(),
            u64::MAX,
            0,
            &catalog,
        )
        .await
        .unwrap();
        let (chunk, bytes) = chunk(b"preparing payload must remain visible");
        writer.put(chunk.clone(), bytes.clone()).await.unwrap();
        let count = delta::MAX_INLINE_DELTA_BYTES / DIGEST_LEN + 1;
        let mut expected = BTreeSet::new();
        for ordinal in 0..count {
            let id = BlobId::new(Digest::hash(&ordinal.to_le_bytes()));
            writer.register_manifest(id);
            expected.insert(id);
        }
        let (reached_tx, reached) = tokio::sync::oneshot::channel();
        let (resume, resume_rx) = tokio::sync::oneshot::channel();
        *writer.catalog_prepare_hook.lock().unwrap() = Some(FlushHandoffHook {
            reached: reached_tx,
            resume: resume_rx,
        });
        let mut prepare = Box::pin(writer.prepare_catalog());
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                _ = reached => {},
                _ = &mut prepare => panic!("preparation did not pause"),
            }
        })
        .await
        .unwrap();
        assert!(!writer.lazy_catalog.read().unwrap().run_refs.is_empty());
        let later = BlobId::new(Digest::hash(b"later local manifest"));
        writer.register_manifest(later);
        expected.insert(later);
        let visible = writer
            .list_manifests()
            .try_collect::<BTreeSet<_>>()
            .await
            .unwrap();
        assert!(
            visible == expected,
            "{outcome}: missing {} manifests, unexpected {}",
            expected.difference(&visible).count(),
            visible.difference(&expected).count()
        );
        assert_eq!(
            writer.get(&chunk.digest).await.unwrap(),
            Some(bytes.clone())
        );
        // Cancellation must drop the underlying future, not only its Pin reference.
        if outcome != "cancel" {
            resume.send(()).unwrap();
            let candidate = tokio::time::timeout(Duration::from_secs(10), &mut prepare)
                .await
                .unwrap()
                .unwrap();
            if outcome == "commit" {
                candidate.commit().unwrap();
            } else {
                candidate.abort().unwrap();
            }
        }
        drop(prepare);
        assert_eq!(
            writer.get(&chunk.digest).await.unwrap(),
            Some(bytes.clone())
        );
        let retry = writer.prepare_catalog().await.unwrap();
        let merged = retry.catalog().unwrap().to_vec();
        retry.commit().unwrap();
        let reader = PackedChunks::open_with_state_catalog(objects, base, u64::MAX, 0, &merged)
            .await
            .unwrap();
        assert_eq!(reader.get(&chunk.digest).await.unwrap(), Some(bytes));
        assert_eq!(
            reader
                .list_manifests()
                .try_collect::<BTreeSet<_>>()
                .await
                .unwrap(),
            expected
        );
    }
}

async fn deferred_manifest_catalog(
    objects: &Arc<dyn ObjectStore>,
    base: &Path,
    manifest: BlobId,
) -> Vec<u8> {
    let mut index = Index {
        manifests_complete: true,
        ..Index::default()
    };
    let catalog = sharded_fixture(objects, base, &index).await;
    index.manifests.insert(manifest);
    let mut mutations = IndexMutations::default();
    mutations.record_manifest_add(manifest);
    let bytes = encode_catalog_run(&CatalogRun {
        first_generation: 2,
        last_generation: 2,
        delta: encode_index_mutations(&index, &mutations).unwrap(),
    })
    .unwrap();
    let digest = Digest::from(blake3::hash(&bytes));
    put_object(
        objects,
        &sharded_path(base, INDEXES_KIND, &digest),
        bytes.clone(),
        true,
    )
    .await
    .unwrap();
    let mut root = decode_delta_catalog(&catalog).unwrap();
    root.generation = 2;
    root.runs.insert(
        0,
        CatalogRunRef {
            digest,
            first_generation: 2,
            last_generation: 2,
            encoded_bytes: bytes.len() as u64,
            query: None,
        },
    );
    encode_delta_catalog(&root).unwrap().to_vec()
}

#[tokio::test]
async fn catalog_sync_materialization_retries_an_empty_replacement() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let base = Path::from("materialization-empty-replacement");
    let removed = BlobId::new(Digest::hash(b"old deferred manifest"));
    let local = BlobId::new(Digest::hash(b"pending local manifest"));
    let catalog = deferred_manifest_catalog(&objects, &base, removed).await;
    let writer = PackedChunks::open_with_state_catalog(objects, base, u64::MAX, 0, &catalog)
        .await
        .unwrap();
    writer.register_manifest(local);
    let (reached_tx, reached) = tokio::sync::oneshot::channel();
    let (resume, resume_rx) = tokio::sync::oneshot::channel();
    *writer.catalog_read_hook.lock().unwrap() = Some(FlushHandoffHook {
        reached: reached_tx,
        resume: resume_rx,
    });
    let read = tokio::spawn({
        let writer = writer.clone();
        async move { writer.list_manifests().try_collect::<BTreeSet<_>>().await }
    });
    tokio::time::timeout(Duration::from_secs(10), reached)
        .await
        .unwrap()
        .unwrap();
    writer
        .synchronize_catalog(CommittedCatalog::next_test_snapshot(
            &PackedChunks::empty_state_catalog().unwrap(),
        ))
        .await
        .unwrap();
    resume.send(()).unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(10), read)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        BTreeSet::from([local])
    );
}

#[tokio::test]
async fn catalog_sync_cancelled_materialization_retry_preserves_pending() {
    for corrupt in [None, Some(false), Some(true)] {
        cancelled_materialization_retry_preserves_pending(corrupt).await;
    }
}

async fn cancelled_materialization_retry_preserves_pending(corrupt: Option<bool>) {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let base = Path::from("materialization-retry-cancellation");
    let old = BlobId::new(Digest::hash(b"old deferred manifest"));
    let new = BlobId::new(Digest::hash(b"new deferred manifest"));
    let local = BlobId::new(Digest::hash(b"pending local manifest"));
    let before = deferred_manifest_catalog(&objects, &base, old).await;
    let after = deferred_manifest_catalog(&objects, &base, new).await;
    let writer =
        PackedChunks::open_with_state_catalog(objects.clone(), base.clone(), u64::MAX, 0, &before)
            .await
            .unwrap();
    writer.register_manifest(local);
    if let Some(corrupt) = corrupt {
        remove_or_corrupt_run(&objects, &base, &before, corrupt).await;
    }
    let (reached_tx, reached) = tokio::sync::oneshot::channel();
    let (resume, resume_rx) = tokio::sync::oneshot::channel();
    *writer.catalog_read_hook.lock().unwrap() = Some(FlushHandoffHook {
        reached: reached_tx,
        resume: resume_rx,
    });
    let read = tokio::spawn({
        let writer = writer.clone();
        async move { writer.list_manifests().try_collect::<BTreeSet<_>>().await }
    });
    tokio::time::timeout(Duration::from_secs(10), reached)
        .await
        .unwrap()
        .unwrap();
    writer
        .synchronize_catalog(CommittedCatalog::next_test_snapshot(&after))
        .await
        .unwrap();
    let (retry_tx, retry_reached) = tokio::sync::oneshot::channel();
    let (_retry_resume, retry_rx) = tokio::sync::oneshot::channel();
    *writer.catalog_read_hook.lock().unwrap() = Some(FlushHandoffHook {
        reached: retry_tx,
        resume: retry_rx,
    });
    resume.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), retry_reached)
        .await
        .unwrap()
        .unwrap();
    read.abort();
    assert!(read.await.unwrap_err().is_cancelled());
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(10),
            writer.list_manifests().try_collect::<BTreeSet<_>>()
        )
        .await
        .unwrap()
        .unwrap(),
        BTreeSet::from([new, local])
    );
    let candidate = writer.prepare_catalog().await.unwrap();
    let merged = candidate.catalog().unwrap().to_vec();
    candidate.commit().unwrap();
    let reader = PackedChunks::open_with_state_catalog(objects, base, u64::MAX, 0, &merged)
        .await
        .unwrap();
    assert_eq!(
        reader
            .list_manifests()
            .try_collect::<BTreeSet<_>>()
            .await
            .unwrap(),
        BTreeSet::from([new, local])
    );
}

#[tokio::test]
async fn catalog_sync_materialization_propagates_run_failures() {
    for corrupt in [false, true] {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let base = Path::from("materialization-run-failure");
        let manifest = BlobId::new(Digest::hash(b"unreadable deferred manifest"));
        let catalog = deferred_manifest_catalog(&objects, &base, manifest).await;
        let writer = PackedChunks::open_with_state_catalog(
            objects.clone(),
            base.clone(),
            u64::MAX,
            0,
            &catalog,
        )
        .await
        .unwrap();
        remove_or_corrupt_run(&objects, &base, &catalog, corrupt).await;
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            writer.list_manifests().try_collect::<Vec<_>>(),
        )
        .await
        .unwrap();
        assert!(
            result.is_err(),
            "missing or corrupt runs must not be hidden by retry"
        );
    }
}

async fn remove_or_corrupt_run(
    objects: &Arc<dyn ObjectStore>,
    base: &Path,
    catalog: &[u8],
    corrupt: bool,
) {
    let root = decode_delta_catalog(catalog).unwrap();
    let run = root.runs.values().next().unwrap();
    let path = sharded_path(base, INDEXES_KIND, &run.digest);
    objects.delete(&path).await.unwrap();
    if corrupt {
        put_object(
            objects,
            &path,
            Bytes::from_static(b"corrupt catalog run"),
            true,
        )
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn catalog_sync_materialization_retries_obsolete_run_failures() {
    for corrupt in [false, true] {
        for empty in [false, true] {
            let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let base = Path::from("obsolete-run-failure");
            let old = BlobId::new(Digest::hash(b"old deferred manifest"));
            let new = BlobId::new(Digest::hash(b"new deferred manifest"));
            let local = BlobId::new(Digest::hash(b"pending local manifest"));
            let before = deferred_manifest_catalog(&objects, &base, old).await;
            let after = if empty {
                PackedChunks::empty_state_catalog().unwrap()
            } else {
                deferred_manifest_catalog(&objects, &base, new).await
            };
            let writer = PackedChunks::open_with_state_catalog(
                objects.clone(),
                base.clone(),
                u64::MAX,
                0,
                &before,
            )
            .await
            .unwrap();
            writer.register_manifest(local);
            remove_or_corrupt_run(&objects, &base, &before, corrupt).await;
            let (reached_tx, reached) = tokio::sync::oneshot::channel();
            let (resume, resume_rx) = tokio::sync::oneshot::channel();
            *writer.catalog_read_hook.lock().unwrap() = Some(FlushHandoffHook {
                reached: reached_tx,
                resume: resume_rx,
            });
            let read = tokio::spawn({
                let writer = writer.clone();
                async move { writer.list_manifests().try_collect::<BTreeSet<_>>().await }
            });
            // Hold the failed load at its completion boundary, then replace the
            // selected catalog before the reader handles that obsolete result.
            tokio::time::timeout(Duration::from_secs(10), reached)
                .await
                .unwrap()
                .unwrap();
            writer
                .synchronize_catalog(CommittedCatalog::next_test_snapshot(&after))
                .await
                .unwrap();
            resume.send(()).unwrap();
            let expected = if empty {
                BTreeSet::from([local])
            } else {
                BTreeSet::from([new, local])
            };
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(10), read)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap(),
                expected,
                "corrupt={corrupt}, empty={empty}"
            );
            let candidate = writer.prepare_catalog().await.unwrap();
            let merged = candidate.catalog().unwrap().to_vec();
            candidate.commit().unwrap();
            let reader = PackedChunks::open_with_state_catalog(objects, base, u64::MAX, 0, &merged)
                .await
                .unwrap();
            assert_eq!(
                reader
                    .list_manifests()
                    .try_collect::<BTreeSet<_>>()
                    .await
                    .unwrap(),
                expected
            );
        }
    }
}

#[tokio::test]
async fn catalog_sync_materialization_reports_replacement_run_failure() {
    for corrupt in [false, true] {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let base = Path::from("replacement-run-failure");
        let old = BlobId::new(Digest::hash(b"old deferred manifest"));
        let new = BlobId::new(Digest::hash(b"new deferred manifest"));
        let local = BlobId::new(Digest::hash(b"pending local manifest"));
        let before = deferred_manifest_catalog(&objects, &base, old).await;
        let after = deferred_manifest_catalog(&objects, &base, new).await;
        let writer = PackedChunks::open_with_state_catalog(
            objects.clone(),
            base.clone(),
            u64::MAX,
            0,
            &before,
        )
        .await
        .unwrap();
        writer.register_manifest(local);
        // Different failure kinds distinguish the replacement's error from the
        // obsolete result: the reader must return the error for its current run.
        remove_or_corrupt_run(&objects, &base, &before, !corrupt).await;
        let (reached_tx, reached) = tokio::sync::oneshot::channel();
        let (resume, resume_rx) = tokio::sync::oneshot::channel();
        *writer.catalog_read_hook.lock().unwrap() = Some(FlushHandoffHook {
            reached: reached_tx,
            resume: resume_rx,
        });
        let read = tokio::spawn({
            let writer = writer.clone();
            async move { writer.list_manifests().try_collect::<BTreeSet<_>>().await }
        });
        tokio::time::timeout(Duration::from_secs(10), reached)
            .await
            .unwrap()
            .unwrap();
        writer
            .synchronize_catalog(CommittedCatalog::next_test_snapshot(&after))
            .await
            .unwrap();
        remove_or_corrupt_run(&objects, &base, &after, corrupt).await;
        resume.send(()).unwrap();
        let error = tokio::time::timeout(Duration::from_secs(10), read)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(
            error.kind(),
            if corrupt {
                io::ErrorKind::Other
            } else {
                io::ErrorKind::NotFound
            }
        );

        // Repairing the current run must allow a fresh attempt, with local work
        // intact and no load/transition lock retained by the failed attempt.
        deferred_manifest_catalog(&objects, &base, new).await;
        assert_eq!(
            tokio::time::timeout(
                Duration::from_secs(10),
                writer.list_manifests().try_collect::<BTreeSet<_>>()
            )
            .await
            .unwrap()
            .unwrap(),
            BTreeSet::from([new, local])
        );
    }
}

#[tokio::test]
async fn catalog_sync_committed_removals_do_not_mask_later_reintroduction() {
    for sharded in [false, true] {
        for observe_successor in [false, true] {
            let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let base = Path::from("late-commit");
            let id = BlobId::new(Digest::hash(b"manifest"));
            let seed = seed_catalog(&objects, &base, sharded, id).await;
            let local = PackedChunks::open_with_state_catalog(
                objects.clone(),
                base.clone(),
                u64::MAX,
                0,
                &seed,
            )
            .await
            .unwrap();
            let (meta, data) = chunk(b"seed payload");
            local.unregister_manifest(id);
            local.delete_many(&[meta.digest]).await.unwrap();
            local.finish_deletions(true).await.unwrap();
            local.remove_sidecars([id]).unwrap();
            let deletion = local.prepare_catalog().await.unwrap();
            let deleted = deletion.catalog().unwrap().to_vec();

            let remote = PackedChunks::open_with_state_catalog(
                objects.clone(),
                base.clone(),
                u64::MAX,
                0,
                &deleted,
            )
            .await
            .unwrap();
            assert!(!remote.catalog_contains_manifest(id).await.unwrap());
            assert!(remote.location(&meta.digest).await.unwrap().is_none());
            remote.register_manifest(id);
            remote.put(meta.clone(), data.clone()).await.unwrap();
            let sidecar = Bytes::from_static(b"new root");
            remote.put_sidecar(id, sidecar.clone()).await.unwrap();
            let readd = remote.prepare_catalog().await.unwrap();
            let latest = readd.catalog().unwrap().to_vec();
            readd.commit().unwrap();

            // The local callback is delayed until either its own root or
            // the next root has already become visible to another reader.
            let observed = if observe_successor { &latest } else { &deleted };
            local
                .synchronize_catalog(CommittedCatalog::next_test_snapshot(observed))
                .await
                .unwrap();
            let later = BlobId::new(Digest::hash(b"later local write"));
            local.register_manifest(later);
            deletion.commit().unwrap();
            assert!(!local.has_pending_sidecars());
            local
                .synchronize_catalog(CommittedCatalog::next_test_snapshot(&latest))
                .await
                .unwrap();
            assert!(local.catalog_contains_manifest(id).await.unwrap());
            assert_eq!(local.get(&meta.digest).await.unwrap(), Some(data.clone()));

            let next = local.prepare_catalog().await.unwrap();
            let catalog = next.catalog().unwrap().to_vec();
            next.commit().unwrap();
            let reader =
                PackedChunks::open_with_state_catalog(objects, base, u64::MAX, 0, &catalog)
                    .await
                    .unwrap();
            assert!(reader.catalog_contains_manifest(id).await.unwrap());
            assert!(reader.catalog_contains_manifest(later).await.unwrap());
            assert_eq!(reader.get(&meta.digest).await.unwrap(), Some(data));
            assert_eq!(
                reader.sidecar(id, SidecarView::Current).await.unwrap(),
                Some(sidecar)
            );
        }
    }
}

#[tokio::test]
async fn catalog_sync_retries_obsolete_pack_shard_failure() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let base = Path::from("obsolete-pack-shard");
    let old = seed_catalog(&objects, &base, true, BlobId::new(Digest::hash(b"old"))).await;
    let writer =
        PackedChunks::open_with_state_catalog(objects.clone(), base.clone(), u64::MAX, 0, &old)
            .await
            .unwrap();
    let (meta, _) = chunk(b"seed payload");
    let pack = writer.location(&meta.digest).await.unwrap().unwrap().pack;
    let shard = writer
        .lazy_catalog
        .read()
        .unwrap()
        .base
        .as_ref()
        .unwrap()
        .map
        .packs[0];
    let (tx, rx) = tokio::sync::oneshot::channel();
    let (resume, wait) = tokio::sync::oneshot::channel();
    *writer.catalog_read_hook.lock().unwrap() = Some(FlushHandoffHook {
        reached: tx,
        resume: wait,
    });
    let hydrate = tokio::spawn({
        let writer = writer.clone();
        async move { writer.ensure_pack_loaded(pack).await }
    });
    tokio::time::timeout(Duration::from_secs(10), rx)
        .await
        .unwrap()
        .unwrap();
    writer
        .synchronize_catalog(CommittedCatalog::next_test_snapshot(
            &PackedChunks::empty_state_catalog().unwrap(),
        ))
        .await
        .unwrap();
    objects
        .delete(&sharded_path(&base, INDEXES_KIND, &shard.digest))
        .await
        .unwrap();
    resume.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), hydrate)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    // Selecting the damaged shard again must surface the storage error.
    writer
        .synchronize_catalog(CommittedCatalog::next_test_snapshot(&old))
        .await
        .unwrap();
    assert_eq!(
        writer.ensure_pack_loaded(pack).await.unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
}

#[tokio::test]
async fn catalog_sync_stale_snapshot_during_publication_flush() {
    use crate::{ChunkedBlobStore, metadata::MetadataStore, repository::Repository};
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("repo.db");
    let state = TursoMetadataStore::open(&database).await.unwrap();
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let open = |objects: Arc<dyn ObjectStore>, catalog: Catalog| async move {
        ChunkedBlobStore::packed_with_catalog(
            objects,
            Path::from("late"),
            1024,
            PackOptions {
                target_size: u64::MAX,
                cache_capacity: 0,
            },
            catalog.as_catalog_ref(),
        )
        .await
        .unwrap()
    };
    let repo = Repository::new(
        open(objects.clone(), PackedChunks::empty_catalog().unwrap()).await,
        state.clone(),
    );
    let session = repo.mutation_session().await.unwrap();
    let a = session.stage_blob(b"A").await.unwrap();
    session.publish_unrooted(vec![a]).await.unwrap();
    let old = state.snapshot().await.unwrap();
    let generation = old.generation().unwrap();
    let old_catalog = old.payload_catalog().unwrap().into_owned();
    drop(old);
    let _hold = repo.retention_hold().await.unwrap();
    let b = session.stage_blob(b"B").await.unwrap();
    let key_b = b.record().key().clone();
    session.publish_unrooted(vec![b]).await.unwrap();
    let c = session.stage_blob(b"C").await.unwrap();
    let writer = repo.payloads().benchmark_packed();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let (resume, wait) = tokio::sync::oneshot::channel();
    *writer.flush_handoff_hook.lock().unwrap() = Some(FlushHandoffHook {
        reached: tx,
        resume: wait,
    });
    let race = async {
        rx.await.unwrap();
        writer
            .synchronize_catalog(CommittedCatalog {
                catalog: old_catalog.as_catalog_ref(),
                metadata_generation: generation,
            })
            .await
            .unwrap();
        resume.send(()).unwrap();
    };
    let (result, _) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(session.publish_unrooted(vec![c]), race)
    })
    .await
    .unwrap();
    result.unwrap();
    let catalog = state
        .snapshot()
        .await
        .unwrap()
        .payload_catalog()
        .unwrap()
        .into_owned();
    let reopened = Repository::new(open(objects, catalog).await, state);
    let hold = reopened.retention_hold().await.unwrap();
    let (_, mut reader) = hold.open_payload(&key_b).await.unwrap().unwrap();
    let mut bytes = vec![];
    reader.read_to_end(&mut bytes).await.unwrap();
    assert_eq!(bytes, b"B");
}
