//! Exercise catalog preparation directly so that removals really displace
//! physical roots. Publishing a new file alone keeps its predecessor live.
use super::*;

const WIDTH: usize = 16;

// Restrict the comparison to the measured inventory. Initial staging,
// index writes and both readback audits always use the production limits.
tokio::task_local!(static SERIAL_INVENTORY: bool);

pub(super) fn inventory_limit(default: usize) -> usize {
    SERIAL_INVENTORY
        .try_with(|&serial| {
            let limit = if serial { 1 } else { default };
            let _ = crate::repository::time_closure_phase("bao_inventory_limit", limit);
            limit
        })
        .unwrap_or(default)
}

fn id(i: usize) -> BlobId {
    BlobId::new(blake3::hash(&(i as u64).to_le_bytes()).into())
}

fn payload(blob: BlobId) -> Bytes {
    Bytes::from(blob.as_digest().as_bytes().repeat(2))
}

// Authenticate each physical pack once and check every indexed slice.
async fn audit(store: &PackedChunks) -> BTreeMap<BlobId, Location> {
    let storage = store.sidecar_storage();
    let (entries, _) = storage.inventory(store.sidecar_root()).await.unwrap();
    let mut packs = BTreeMap::new();
    for (&blob, &location) in &entries {
        packs
            .entry(location.pack)
            .or_insert_with(Vec::new)
            .push((blob, location));
    }
    for (pack, live) in packs {
        let bytes = storage.read("bao-packs", pack, PACK_LIMIT).await.unwrap();
        let original = decode_pack(&bytes).unwrap();
        for (blob, location) in live {
            let (offset, length) = original[&blob];
            assert_eq!((offset, length), (location.offset, location.length));
            assert_eq!(
                bytes.slice(offset as usize..(offset + length) as usize),
                payload(blob)
            );
        }
    }
    entries
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "run through benchmark run bulk-closure"]
async fn benchmark_bulk_compaction() {
    let (writers, case) = crate::repository::writer_case();
    let [total, packs, remove]: [usize; 3] = case
        .strip_prefix("compact-")
        .unwrap()
        .split('-')
        .map(|s| s.parse().unwrap())
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    assert!(packs * WIDTH <= total && (1..=WIDTH).contains(&remove));
    let dir = tempfile::tempdir().unwrap();
    let (objects, local): (Arc<dyn ObjectStore>, _) =
        match std::env::var("CASITA_BULK_BACKEND").unwrap().as_str() {
            "local" => {
                let fs = object_store::local::LocalFileSystem::new_with_prefix(dir.path())
                    .unwrap()
                    .with_fsync(true);
                let local = LocalDurability::new(fs.clone(), dir.path()).unwrap();
                (Arc::new(fs), Some(local))
            }
            "memory" => (Arc::new(object_store::memory::InMemory::new()), None),
            _ => panic!("unknown backend"),
        };
    let open = async |base: Path, catalog: &[u8]| {
        PackedChunks::open_with_initial_catalog(
            objects.clone(),
            base,
            u64::MAX,
            0,
            Some(catalog),
            local.clone(),
        )
        .await
    };
    let empty = PackedChunks::empty_state_catalog().unwrap();
    let removed = |i: usize| i < WIDTH * packs && i % WIDTH < remove;
    let mut fixtures = Vec::new();
    for writer in 0..writers {
        // Independent catalog namespaces share the runtime and disk.
        let base = if writers == 1 {
            Path::default()
        } else {
            Path::from(format!("writer-{writer}"))
        };
        let store = open(base.clone(), &empty).await.unwrap();
        for i in 0..total {
            let blob = id(i);
            store.put_sidecar(blob, payload(blob)).await.unwrap();
            if i < WIDTH * packs && (i + 1).is_multiple_of(WIDTH) {
                store.flush_sidecars().await.unwrap();
            }
        }
        let initial = store.prepare_catalog().await.unwrap();
        let previous = initial.catalog().unwrap().to_vec();
        initial.commit().unwrap();
        store
            .remove_sidecars((0..total).filter(|&i| removed(i)).map(id))
            .unwrap();
        fixtures.push((base, store, previous));
    }
    let serial = std::env::var_os("CASITA_BULK_SERIAL_INVENTORY").is_some();
    let jobs = fixtures.iter().map(|(_, store, _)| async move {
        let next = store.prepare_catalog().await.unwrap();
        let catalog = next.catalog().unwrap().to_vec();
        next.commit().unwrap();
        catalog
    });
    let catalogs = SERIAL_INVENTORY
        .scope(serial, crate::repository::measure_writers(jobs))
        .await;
    for ((base, store, previous), current) in fixtures.into_iter().zip(catalogs) {
        drop(store);
        let old = audit(&open(base.clone(), &previous).await.unwrap()).await;
        let new = audit(&open(base, &current).await.unwrap()).await;
        assert_eq!(old.len(), total);
        assert_eq!(new.len(), total - packs * remove);
        for i in 0..total {
            let blob = id(i);
            let before = old[&blob];
            if i < WIDTH * packs {
                assert_eq!(before.pack, old[&id(i / WIDTH * WIDTH)].pack);
            }
            if removed(i) {
                assert!(!new.contains_key(&blob));
            } else if i < WIDTH * packs && remove * 2 >= WIDTH {
                assert_ne!(before.pack, new[&blob].pack);
            } else {
                assert_eq!(before, new[&blob]);
            }
        }
    }
}

// A 64-byte value plus the 40-byte row fits 630 times with four bytes
// to spare. Combine 91 sparse packs into a full pack and seven more rows.
#[tokio::test]
async fn compacted_packs_obey_the_byte_limit_across_abort_and_retry() {
    let objects = Arc::new(object_store::memory::InMemory::new());
    let open = |catalog| {
        PackedChunks::open_with_state_catalog(
            objects.clone(),
            Path::default(),
            u64::MAX,
            0,
            catalog,
        )
    };
    let empty = PackedChunks::empty_state_catalog().unwrap();
    let store = open(&empty).await.unwrap();
    let total = 91 * WIDTH;
    for i in 0..total {
        store.put_sidecar(id(i), payload(id(i))).await.unwrap();
        if (i + 1).is_multiple_of(WIDTH) {
            store.flush_sidecars().await.unwrap();
        }
    }
    let initial = store.prepare_catalog().await.unwrap();
    let old = initial.catalog().unwrap().to_vec();
    initial.commit().unwrap();
    store
        .remove_sidecars((0..total).filter(|i| i % WIDTH < 9).map(id))
        .unwrap();
    let first = store.prepare_catalog().await.unwrap();
    drop(first);
    assert_eq!(audit(&store).await.len(), total);
    store.prepare_catalog().await.unwrap().commit().unwrap();
    let current = audit(&store).await;
    let mut counts = BTreeMap::new();
    for i in 0..total {
        if i % WIDTH < 9 {
            assert!(!current.contains_key(&id(i)));
        } else {
            *counts.entry(current[&id(i)].pack).or_insert(0) += 1;
        }
    }
    let mut counts: Vec<_> = counts.into_values().collect();
    counts.sort_unstable();
    assert_eq!(counts, [7, 630]);
    assert_eq!(audit(&open(&old).await.unwrap()).await.len(), total);
}
