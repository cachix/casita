//! Isolated physical checkpoint experiments. These do not change WAL policy.

use super::*;

fn record(index: u32) -> ObjectRecord {
    let key = ObjectKey::new(
        crate::NamespaceId::try_from("benchmark.logical.v1").unwrap(),
        index.to_be_bytes().to_vec(),
    )
    .unwrap();
    let payload = crate::BlobId::new(crate::Digest::hash(&index.to_le_bytes()));
    ObjectRecord::new(key, payload, 4, Vec::new()).unwrap()
}

/// Real shard reads, encodings, and writes with synthetic evenly spread
/// additions. WAL network operations are deliberately outside this experiment.
#[tokio::test]
#[ignore = "release-mode checkpoint amplification experiment"]
async fn checkpoint_window_amplification() {
    let groups: u32 = std::env::var("CASITA_CHECKPOINT_GROUPS")
        .ok()
        .map(|n| n.parse().unwrap())
        .unwrap_or(16);
    let entries: u32 = 1024;
    let generations: u32 = 128;
    for interval in [9u32, 64, 128] {
        let storage: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let shards = ObjectShardStorage::new(storage, "experiment".into(), 0);
        let mut map = StateShardMap::default();
        for group in 0..groups {
            let objects = (0..entries)
                .map(|n| StoredObject::unvalidated(record(group * 1_000_000 + n * 512)))
                .collect::<Vec<_>>();
            let encoded = encode_object_shard(&objects).unwrap();
            shards.put(&encoded).await.unwrap();
            append_object_shard_reference(&mut map, encoded.reference);
        }
        let mut state = StateData::empty().unwrap();
        state.base_objects = Arc::new(map);
        shards.reset_stats();
        let started = Instant::now();
        let mut written_bytes = 0u64;
        let mut checkpoints = 0u32;
        let mut peak_overlay_bytes = 0usize;
        for generation in 0..generations {
            for group in 0..groups {
                let object = record(group * 1_000_000 + generation * 2 + 1);
                state
                    .birth_generations
                    .insert(object.key().clone(), u64::from(generation) + 1);
                state.generation = u64::from(generation) + 1;
                state.objects.insert(object.key().clone(), object);
            }
            let overlay_bytes = state
                .objects
                .values()
                .map(|record| record.encode().len())
                .sum();
            peak_overlay_bytes = peak_overlay_bytes.max(overlay_bytes);
            if (generation + 1) % interval == 0 || generation + 1 == generations {
                let before = state
                    .base_objects
                    .objects
                    .iter()
                    .map(|shard| shard.digest)
                    .collect::<BTreeSet<_>>();
                state = compact_state_objects(&shards, &state).await.unwrap();
                written_bytes += state
                    .base_objects
                    .objects
                    .iter()
                    .filter(|shard| !before.contains(&shard.digest))
                    .map(|shard| shard.encoded_bytes)
                    .sum::<u64>();
                checkpoints += 1;
            }
        }
        let nanos = started.elapsed().as_nanos();
        let stats = shards.stats();
        assert_eq!(
            state.base_objects.object_count,
            u64::from(groups * (entries + generations))
        );
        for group in 0..groups {
            for generation in [0, generations - 1] {
                let expected = record(group * 1_000_000 + generation * 2 + 1);
                assert_eq!(
                    shards
                        .lookup::<StoredObject>(state.base_objects.as_ref(), expected.key())
                        .await
                        .unwrap()
                        .unwrap()
                        .record,
                    expected
                );
            }
        }
        println!(
            "checkpoint-experiment {}",
            serde_json::json!({
                "interval": interval, "groups": groups, "initial_objects": groups * entries,
                "generations": generations, "added_objects": groups * generations,
                "checkpoints": checkpoints, "shard_get_requests": stats.get_requests,
                "shard_get_bytes": stats.get_bytes, "shard_put_requests": stats.put_requests,
                "shard_put_bytes": written_bytes, "peak_overlay_encoded_bytes": peak_overlay_bytes,
                "wall_nanos": nanos, "validated": true,
            })
        );
    }
}

/// Retain evenly spaced records on both sides of the half-live threshold.
async fn collect_checkpoint(shards: &ObjectShardStorage, counts: &[usize]) {
    const TOTAL: usize = 4096;
    let entries = (0..TOTAL as u32)
        .map(|n| {
            let entry = StoredObject::unvalidated(record(n)).born_at(n.into());
            if n % 3 == 0 { entry.witnessed() } else { entry }
        })
        .collect::<Vec<_>>();
    let shard = encode_object_shard(&entries).unwrap();
    shards.put(&shard).await.unwrap();
    let mut state = StateData::empty().unwrap();
    state.generation = TOTAL as u64;
    append_object_shard_reference(Arc::make_mut(&mut state.base_objects), shard.reference);
    for &count in counts {
        let expected = (0..count)
            .map(|n| &entries[n * TOTAL / count])
            .collect::<Vec<_>>();
        let keys = expected
            .iter()
            .map(|entry| entry.record.key().clone())
            .collect();
        let mutation = MetadataMutation::install_retained_objects(keys);
        let retained = mutation.retained_objects().cloned();
        let input = state.clone();
        shards.reset_stats();
        let started = Instant::now();
        let (output, result) = apply_mutation(shards, input, mutation, retained, None)
            .await
            .unwrap();
        let nanos = started.elapsed().as_nanos();
        report_reads(shards, &format!("retain_{count}"), nanos);
        assert_eq!(result.objects_removed, TOTAL - count);
        assert_eq!(output.base_objects.objects.len(), 1);
        let stored = shards.read(&output.base_objects.objects[0]).await.unwrap();
        assert!(stored.iter().eq(expected));
    }
}

fn report_reads(shards: &ObjectShardStorage, prefix: &str, nanos: u128) {
    let stats = shards.stats();
    println!(
        "{prefix}_nanos {nanos} {prefix}_shard_reads {} {prefix}_shard_gets {}",
        stats.cache_hits + stats.coalesced_reads + stats.get_requests,
        stats.get_requests
    );
}

/// Each pass requests one key per shard. Check the complete records and
/// distinguish a cold fetch from rereading a working set that almost fits.
pub(super) async fn cold_reads(storage: Arc<dyn object_store::ObjectStore>) {
    let writer = ObjectShardStorage::new(storage.clone(), "cold".into(), 0);
    let mut state = StateData::empty().unwrap();
    let children = (8192..8256)
        .map(|n| record(n).key().clone())
        .collect::<Vec<_>>();
    let mut expected = Vec::new();
    for shard in 0..8 {
        let entries = (0..512)
            .map(|row| linked_parent(shard * 512 + row, &children))
            .collect::<Vec<_>>();
        expected.push(entries[0].record.clone());
        append_checkpoint_entries(&writer, &mut state, &entries).await;
    }
    let map = &state.base_objects;
    let bytes = map
        .objects
        .iter()
        .map(|shard| shard.encoded_bytes as usize)
        .sum::<usize>();
    for (size, capacity) in [
        ("off", 0),
        ("half", bytes / 2),
        ("short", bytes - 1),
        ("full", bytes),
    ] {
        for width in [1, 2, 3, 4, 5, 8] {
            if size != "off" && width != 8 {
                continue;
            }
            let shards = ObjectShardStorage::new(storage.clone(), "cold".into(), capacity);
            let keys = expected[..width]
                .iter()
                .map(ObjectRecord::key)
                .collect::<Vec<_>>();
            for pass in ["cold", "repeat"] {
                measure_shard_reads(
                    &shards,
                    map,
                    &keys,
                    &expected[..width],
                    &format!("s3_{size}_{width}_{pass}"),
                )
                .await;
                if pass == "cold" || capacity == 0 {
                    assert_eq!(shards.stats().get_requests, width as u64);
                } else if capacity == bytes {
                    assert_eq!(shards.stats().get_requests, 0);
                }
            }
        }
    }
    // Poll all callers together while the first GET is pending. No cache
    // entry can serve a later caller or mask a duplicate transfer.
    let mut shared = writer.clone();
    shared.delay_fetch(map.objects[0].digest, std::time::Duration::from_millis(12));
    let keys = [expected[0].key()];
    for callers in [1, 2, 4, 5] {
        shared.reset_stats();
        let started = Instant::now();
        let reads = (0..callers).map(|_| shared.lookup_batch::<ObjectRecord>(map, &keys));
        let results = futures::future::join_all(reads).await;
        report_reads(
            &shared,
            &format!("s3_shared_{callers}"),
            started.elapsed().as_nanos(),
        );
        for result in results {
            assert_eq!(result.into_entries().unwrap(), [Some(expected[0].clone())]);
        }
        assert_eq!(shared.stats().get_requests, 1);
        assert_eq!(shared.stats().coalesced_reads, callers - 1);
    }
    // Uneven shard sizes and a slow first or last response expose waits
    // between successive groups. Disable caching to isolate the transfers.
    let mut uneven = StateData::empty().unwrap();
    let mut expected = Vec::new();
    for (shard, rows) in [512, 64, 256, 128, 32, 384, 192, 96]
        .into_iter()
        .enumerate()
    {
        let entries = (0..rows)
            .map(|row| linked_parent(9000 + shard as u32 * 512 + row, &children))
            .collect::<Vec<_>>();
        expected.push(entries[0].record.clone());
        append_checkpoint_entries(&writer, &mut uneven, &entries).await;
    }
    let map = &uneven.base_objects;
    let keys = expected.iter().map(ObjectRecord::key).collect::<Vec<_>>();
    for (case, delayed) in [
        ("s3_uneven", None),
        ("s3_slow_first", map.objects.first()),
        ("s3_slow_last", map.objects.last()),
    ] {
        let mut reader = writer.clone();
        if let Some(shard) = delayed {
            reader.delay_fetch(shard.digest, std::time::Duration::from_millis(12));
        }
        measure_shard_reads(&reader, map, &keys, &expected, case).await;
        assert_eq!(reader.stats().get_requests, 8);
    }
    println!("s3_validated 1 s3_working_bytes {bytes}");
}

/// Alternate keys between two shards across batch and sorting boundaries.
async fn interleaved_witnesses(shards: &ObjectShardStorage) {
    let mut state = StateData::empty().unwrap();
    for range in [0..2049, 2049..4098] {
        let entries = range
            .map(|index| {
                let entry = StoredObject::unvalidated(record(index));
                if index % 5 == 0 {
                    entry.witnessed()
                } else {
                    entry
                }
            })
            .collect::<Vec<_>>();
        let shard = encode_object_shard(&entries).unwrap();
        shards.put(&shard).await.unwrap();
        append_object_shard_reference(Arc::make_mut(&mut state.base_objects), shard.reference);
    }
    let snapshot = S3WalSnapshot {
        state: Arc::new(state),
        shards: shards.clone(),
    };
    for count in [511, 512, 513, 1023, 1024, 1025, 4095, 4096, 4097] {
        let indexes = (0..2049)
            .flat_map(|index| [index, index + 2049])
            .take(count);
        let keys = indexes
            .clone()
            .map(|index| record(index).key().clone())
            .collect::<Vec<_>>();
        shards.reset_stats();
        let started = Instant::now();
        let found = snapshot.validated_closures(&keys).await.unwrap();
        let nanos = started.elapsed().as_nanos();
        assert!(found.into_iter().eq(indexes.map(|index| index % 5 == 0)));
        report_reads(shards, &format!("witness_interleaved_{count}"), nanos);
    }
}

// Separate processes keep the peak RSS of one retention strategy out of the other.
async fn isolated_collection(count: usize) {
    let storage: Arc<dyn object_store::ObjectStore> =
        Arc::new(object_store::memory::InMemory::new());
    let shards = ObjectShardStorage::new(storage, "collection".into(), DEFAULT_SHARD_CACHE_BYTES);
    collect_checkpoint(&shards, &[count]).await;
    println!("collection_validated 1");
}

async fn measure_shard_reads(
    shards: &ObjectShardStorage,
    map: &StateShardMap,
    keys: &[&ObjectKey],
    expected: &[ObjectRecord],
    case: &str,
) {
    shards.reset_stats();
    let started = Instant::now();
    let found = shards
        .lookup_batch::<ObjectRecord>(map, keys)
        .await
        .into_entries()
        .unwrap();
    report_reads(shards, case, started.elapsed().as_nanos());
    assert!(
        found
            .into_iter()
            .map(Option::unwrap)
            .eq(expected.iter().cloned())
    );
}

#[tokio::test]
#[ignore = "run through benchmark run s3wal-collection-dense"]
async fn benchmark_dense_collection() {
    isolated_collection(2048).await;
}

#[tokio::test]
#[ignore = "run through benchmark run s3wal-collection-sparse"]
async fn benchmark_sparse_collection() {
    isolated_collection(2047).await;
}

/// A wide root over parents that all link to the same leaves. Leave the
/// last leaf out of the checkpoint to exercise missing-link diagnostics,
/// then supply it in the overlay for the timed walk.
async fn walk_checkpoint(shards: &ObjectShardStorage, width: u32, leaves: u32) {
    let last = width + leaves;
    let linked = |index, children: std::ops::RangeInclusive<u32>| {
        let base = record(index);
        let links = children.map(|n| record(n).key().clone()).collect();
        let record = ObjectRecord::new(base.key().clone(), base.payload(), 4, links).unwrap();
        StoredObject::unvalidated(record)
    };
    let mut entries = vec![linked(0, 1..=width)];
    entries.extend((1..=width).map(|n| linked(n, width + 1..=last)));
    entries.extend((width + 1..last).map(|n| StoredObject::unvalidated(record(n))));
    let shard = encode_object_shard(&entries).unwrap();
    drop(entries);
    shards.put(&shard).await.unwrap();
    let mut state = StateData::empty().unwrap();
    append_object_shard_reference(Arc::make_mut(&mut state.base_objects), shard.reference);
    let named = [record(0).key().clone()];
    let witnesses = BTreeSet::new();
    let leaf = record(last);
    assert!(matches!(
        validate_root_closures_sharded(shards, &state, &named, &witnesses).await,
        Err(MetadataError::MissingObject { missing, from: Some(parent) })
            if missing == *leaf.key() && parent == *record(1).key()
    ));
    state.birth_generations.insert(leaf.key().clone(), 0);
    state.objects.insert(leaf.key().clone(), leaf);

    shards.reset_stats();
    let started = Instant::now();
    validate_root_closures_sharded(shards, &state, &named, &witnesses)
        .await
        .unwrap();
    let nanos = started.elapsed().as_nanos();
    let stats = shards.stats();
    assert_eq!(stats.get_requests, 0);
    assert!(stats.cache_hits > 0);
    let prefix = format!("walk_{width}_links_{leaves}");
    report_reads(shards, &prefix, nanos);
}

/// Keep the checkpoint fixed while varying the number of requested witnesses.
async fn witness_checkpoint(shards: &ObjectShardStorage, links: u32) {
    const WIDTH: u32 = 513;
    let key = |index| record(index).key().clone();
    let children = (WIDTH..WIDTH + links).map(key).collect::<Vec<_>>();
    let mut entries = (0..WIDTH)
        .map(|index| {
            let parent =
                ObjectRecord::new(key(index), record(index).payload(), 4, children.clone())
                    .unwrap();
            let entry = StoredObject::unvalidated(parent);
            if index % 3 == 0 {
                entry.witnessed()
            } else {
                entry
            }
        })
        .collect::<Vec<_>>();
    entries.extend((WIDTH..WIDTH + links).map(|index| StoredObject::unvalidated(record(index))));
    let shard = encode_object_shard(&entries).unwrap();
    shards.put(&shard).await.unwrap();
    let mut state = StateData::empty().unwrap();
    append_object_shard_reference(Arc::make_mut(&mut state.base_objects), shard.reference);
    let overlay = WIDTH + links;
    state.objects.insert(key(overlay), record(overlay));
    state.birth_generations.insert(key(overlay), 0);
    state.validated.insert(key(WIDTH));
    let snapshot = S3WalSnapshot {
        state: Arc::new(state),
        shards: shards.clone(),
    };
    let mixed = [1, WIDTH, overlay, 0, overlay + 1, 1, 0].map(key);
    assert_eq!(
        snapshot.validated_closures(&mixed).await.unwrap(),
        [false, true, false, true, false, false, true]
    );
    for count in [511, 512, 513] {
        let keys = (0..count).map(key).collect::<Vec<_>>();
        let expected = (0..count).map(|index| index % 3 == 0).collect::<Vec<_>>();
        shards.reset_stats();
        let started = Instant::now();
        let found = snapshot.validated_closures(&keys).await.unwrap();
        let nanos = started.elapsed().as_nanos();
        assert_eq!(found, expected);
        report_reads(shards, &format!("witness_{count}_links_{links}"), nanos);
    }
}

#[tokio::test]
#[ignore = "run through benchmark run s3wal-checkpoint-traversal"]
async fn benchmark_checkpoint_traversal() {
    let storage: Arc<dyn object_store::ObjectStore> =
        Arc::new(object_store::memory::InMemory::new());
    let shards = ObjectShardStorage::new(
        storage.clone(),
        "traversal".into(),
        DEFAULT_SHARD_CACHE_BYTES,
    );
    checkpoint_buffer_reuse(storage, &shards).await;
    for width in [511, 512, 513, 8192] {
        walk_checkpoint(&shards, width, 1).await;
    }
    walk_checkpoint(&shards, 513, 64).await;
    interleaved_witnesses(&shards).await;
    for links in [1, 64] {
        witness_checkpoint(&shards, links).await;
    }
    collect_checkpoint(&shards, &[1023, 1024, 1025, 2047, 2048, 2049]).await;
    crate::flush_repository_leases().await.unwrap();
    println!("traversal_validated 1");
}

async fn checkpoint_buffer_reuse(
    storage: Arc<dyn object_store::ObjectStore>,
    shards: &ObjectShardStorage,
) {
    let entries = (0..8192)
        .map(|n| StoredObject::unvalidated(record(n)))
        .collect::<Vec<_>>();
    let shard = encode_object_shard(&entries).unwrap();
    shards.put(&shard).await.unwrap();
    let mut map = StateShardMap::default();
    append_object_shard_reference(&mut map, shard.reference);
    let size = shard.bytes.len();
    for (case, capacity) in [("buffer_short", size - 1), ("buffer_exact", size)] {
        let reader = ObjectShardStorage::new(storage.clone(), "traversal".into(), capacity);
        let started = Instant::now();
        for entry in [&entries[0], &entries[8191]] {
            assert_eq!(
                reader
                    .lookup::<StoredObject>(&map, entry.record.key())
                    .await
                    .unwrap()
                    .as_ref(),
                Some(entry)
            );
        }
        report_reads(&reader, case, started.elapsed().as_nanos());
        assert_eq!(
            reader.stats().get_requests,
            if capacity == size { 1 } else { 2 }
        );
    }
}

async fn measure_checkpoint<T>(
    shards: &ObjectShardStorage,
    prefix: &str,
    budget_mib: u64,
    operation: impl Future<Output = Result<T, MetadataError>>,
) -> T {
    let mut tracker = DecodedRecordTracker::default();
    shards.reset_stats();
    let started = Instant::now();
    let result = tracker
        .measure(budget_mib * 1024 * 1024, operation)
        .await
        .unwrap();
    report_reads(shards, prefix, started.elapsed().as_nanos());
    println!(
        "{prefix}_peak_records {} {prefix}_peak_links {}",
        tracker.peak(),
        tracker.peak_links()
    );
    result
}

async fn append_checkpoint_entries(
    shards: &ObjectShardStorage,
    state: &mut StateData,
    entries: &[StoredObject],
) {
    let shard = encode_object_shard(entries).unwrap();
    shards.put(&shard).await.unwrap();
    append_object_shard_reference(Arc::make_mut(&mut state.base_objects), shard.reference);
}

fn linked_parent(index: u32, links: &[ObjectKey]) -> StoredObject {
    let base = record(index);
    let parent = ObjectRecord::new(base.key().clone(), base.payload(), 4, links.to_vec()).unwrap();
    StoredObject::unvalidated(parent)
}

/// Decode exactly what the writer can append. Only applying the decoded
/// tail is timed, and it must reproduce the writer's complete logical state.
async fn measure_replay(
    shards: &ObjectShardStorage,
    prefix: &str,
    base: &StateData,
    committed: &StateData,
    tail: &[StateDelta],
) {
    let position = s3wal::LogPosition::from_offset(1);
    let bytes = encode_commit_delta(position, tail).expect("tail fits one WAL record");
    let (decoded_position, decoded) = decode_delta_record(&bytes).unwrap();
    assert_eq!(decoded_position, position);
    assert_eq!(decoded, tail);
    println!("{prefix}_bytes {}", bytes.len());
    let mut replayed = base.clone();
    measure_checkpoint(shards, prefix, 16, async {
        for delta in &decoded {
            apply_delta(shards, &mut replayed, delta).await?;
        }
        Ok(())
    })
    .await;
    assert_eq!(replayed.revision, committed.revision);
    assert_eq!(replayed.generation, committed.generation);
    assert_eq!(replayed.base_objects, committed.base_objects);
    assert_eq!(replayed.objects, committed.objects);
    assert_eq!(replayed.birth_generations, committed.birth_generations);
    assert_eq!(replayed.roots, committed.roots);
    assert_eq!(replayed.root_count, committed.root_count);
    assert_eq!(replayed.validated, committed.validated);
    assert_eq!(replayed.payload_catalog, committed.payload_catalog);
}

async fn replay_objects(shards: &ObjectShardStorage, links: usize) {
    use crate::format::{FormatLimits, FormatRegistry};
    use crate::{BlobId, Digest, Directory, Node, PathComponent};
    use std::io::Cursor;

    let formats = FormatRegistry::builtin();
    let limits = FormatLimits::default();
    let mut checkpoint = Vec::new();
    let mut children = Vec::new();
    for index in 0..links {
        let body = (index as u64).to_le_bytes();
        let blob = BlobId::new(Digest::hash(&body));
        children.push(blob);
        checkpoint.push(StoredObject::unvalidated(
            ObjectRecord::new(ObjectKey::blob(blob), blob, 8, Vec::new()).unwrap(),
        ));
    }
    // Alternate base and new keys in canonical order so every addition is
    // a gap inside a shard, even at the edges of a lookup window.
    let mut objects = Vec::new();
    for index in 0..1027_u32 {
        let (key, bytes) = if children.is_empty() {
            let bytes = index.to_le_bytes().to_vec();
            (ObjectKey::blob(BlobId::new(Digest::hash(&bytes))), bytes)
        } else {
            let directory =
                Directory::try_from_iter(children.iter().enumerate().map(|(child, &digest)| {
                    (
                        PathComponent::try_from(format!("{index}-{child}").as_str()).unwrap(),
                        Node::File {
                            digest,
                            size: 8,
                            executable: false,
                        },
                    )
                }))
                .unwrap();
            (ObjectKey::directory(directory.digest()), directory.encode())
        };
        objects.push(
            formats
                .verify(&key, &mut Cursor::new(bytes), &limits)
                .await
                .unwrap(),
        );
    }
    objects.sort_unstable_by(|left, right| left.record().key().cmp(right.record().key()));
    let mut additions = Vec::new();
    for (index, object) in objects.into_iter().enumerate() {
        if index % 2 == 0 {
            checkpoint.push(StoredObject::unvalidated(object.into_record()));
        } else {
            additions.push(object);
        }
    }
    checkpoint.sort_unstable_by(|left, right| left.record.key().cmp(right.record.key()));
    let mut base = StateData::empty().unwrap();
    append_checkpoint_entries(shards, &mut base, &checkpoint).await;
    for count in [511, 512, 513] {
        for commits in [1, MAX_TAIL_DELTAS] {
            let mut committed = base.clone();
            let mut tail = Vec::new();
            for group in additions[..count].chunks(count.div_ceil(commits)) {
                let mut mutation = MetadataMutation::new();
                for object in group.iter().rev() {
                    mutation.add_object(object.clone());
                }
                let mut delta = StateDelta::for_mutation(committed.revision, &mutation);
                let (next, result) =
                    apply_mutation(shards, committed, mutation, None, Some(&mut delta))
                        .await
                        .unwrap();
                assert_eq!(result.objects_inserted, group.len());
                delta.revision = result.revision;
                tail.push(delta);
                committed = next;
            }
            assert_eq!(tail.len(), commits);
            assert_eq!(committed.objects.len(), count);
            measure_replay(
                shards,
                &format!("objects_{count}_links_{links}_tail_{commits}"),
                &base,
                &committed,
                &tail,
            )
            .await;
        }
    }
}

/// The payload catalog is opaque to s3wal. Vary its size by one byte to
/// exercise the exact encoded record limit without changing object keys.
async fn check_replay_rollover(shards: &ObjectShardStorage) {
    let base = StateData::empty().unwrap();
    let position = s3wal::LogPosition::from_offset(1);
    let mut mutation = MetadataMutation::new();
    mutation.set_payload_catalog(vec![1]);
    let overhead = encode_delta_record(
        position,
        &[StateDelta::for_mutation(base.revision, &mutation)],
    )
    .len()
        - 1;
    for size in [
        MAX_DELTA_RECORD_BYTES - 1,
        MAX_DELTA_RECORD_BYTES,
        MAX_DELTA_RECORD_BYTES + 1,
    ] {
        let mut mutation = MetadataMutation::new();
        mutation.set_payload_catalog(vec![1; size - overhead]);
        let mut delta = StateDelta::for_mutation(base.revision, &mutation);
        let (committed, result) =
            apply_mutation(shards, base.clone(), mutation, None, Some(&mut delta))
                .await
                .unwrap();
        delta.revision = result.revision;
        let tail = [delta];
        assert_eq!(encode_delta_record(position, &tail).len(), size);
        if size > MAX_DELTA_RECORD_BYTES {
            assert!(encode_commit_delta(position, &tail).is_none());
        } else {
            measure_replay(shards, &format!("catalog_{size}"), &base, &committed, &tail).await;
        }
    }
}

#[tokio::test]
#[ignore = "run through benchmark run s3wal-checkpoint-replay"]
async fn benchmark_checkpoint_replay() {
    let storage: Arc<dyn object_store::ObjectStore> =
        Arc::new(object_store::memory::InMemory::new());
    let shards = ObjectShardStorage::new(storage, "replay".into(), DEFAULT_SHARD_CACHE_BYTES);
    for links in [0, 8] {
        replay_objects(&shards, links).await;
    }
    check_replay_rollover(&shards).await;
    crate::flush_repository_leases().await.unwrap();
    println!("replay_validated 1");
}

async fn witness_changes(shards: &ObjectShardStorage, links: u32) {
    const WIDTH: u32 = 513;
    let key = |index| record(index).key().clone();
    let children = (WIDTH..WIDTH + links).map(key).collect::<Vec<_>>();
    let entries = (0..WIDTH)
        .map(|index| linked_parent(index, &children))
        .chain((WIDTH..WIDTH + links).map(|index| StoredObject::unvalidated(record(index))))
        .collect::<Vec<_>>();
    let mut state = StateData::empty().unwrap();
    append_checkpoint_entries(shards, &mut state, &entries).await;
    drop(entries);
    // Hold routing, verification and result cardinality fixed. Only the
    // checked projection parses the selected records' link lists.
    let keys = (0..512).map(key).collect::<Vec<_>>();
    let refs = keys.iter().collect::<Vec<_>>();
    for pass in 0..2 {
        let prefix = format!("projection_{links}_{pass}");
        let bits = measure_checkpoint(shards, &format!("{prefix}_bits"), 16, async {
            shards
                .lookup_batch::<ClosureWitness>(&state.base_objects, &refs)
                .await
                .into_entries()
        })
        .await;
        let checked = measure_checkpoint(shards, &format!("{prefix}_checked"), 16, async {
            shards
                .lookup_batch::<CheckedClosureWitness>(&state.base_objects, &refs)
                .await
                .into_entries()
        })
        .await;
        assert_eq!(bits, vec![Some(ClosureWitness::Absent); 512]);
        assert!(checked.into_iter().map(|v| v.map(|c| c.witness)).eq(bits));
    }
    for count in [511, 512, 513] {
        let expected = (0..count).map(key).collect::<BTreeSet<_>>();
        let mut mutation = MetadataMutation::new();
        mutation.mark_validated_closures(expected.iter().cloned());
        let mut delta = StateDelta::for_mutation(state.revision, &mutation);
        let (committed, result) = measure_checkpoint(
            shards,
            &format!("record_{count}_links_{links}"),
            64,
            apply_mutation(shards, state.clone(), mutation, None, Some(&mut delta)),
        )
        .await;
        assert_eq!(committed.validated, expected);
        assert!(delta.validated.iter().eq(expected.iter()));
        assert!(delta.objects.is_empty());
        delta.revision = result.revision;
        measure_replay(
            shards,
            &format!("replay_{count}_links_{links}"),
            &state,
            &committed,
            &[delta],
        )
        .await;
    }
}

const LOOKUP_BUDGETS_MIB: &[u64] = &[8, 16, 32, 64];
const PARENTS: u32 = 8192;

/// One short list and seven long lists per group. Both selections touch the
/// same blocks. The first shard holds two blocks and exceeds the smallest budget.
async fn shared_checkpoint(shards: &ObjectShardStorage, leaves: &[StoredObject]) -> StateData {
    let children = leaves
        .iter()
        .map(|entry| entry.record.key().clone())
        .collect::<Vec<_>>();
    let mut state = StateData::empty().unwrap();
    state.generation = PARENTS.into();
    let mut first = 0;
    for end in (1024..=PARENTS).step_by(512) {
        let entries = (first..end)
            .map(|index| {
                let links = if index % 8 == 0 {
                    &children[..1]
                } else {
                    &children
                };
                linked_parent(index, links).born_at(index.into())
            })
            .collect::<Vec<_>>();
        append_checkpoint_entries(shards, &mut state, &entries).await;
        first = end;
    }
    let parents = &state.base_objects.objects;
    let bytes = parents.iter().map(|shard| shard.encoded_bytes).sum::<u64>();
    assert!(parents[0].encoded_bytes > 8 * 1024 * 1024);
    assert!(bytes > 64 * 1024 * 1024);
    println!(
        "parent_bytes {bytes} largest_shard_bytes {}",
        parents[0].encoded_bytes
    );
    append_checkpoint_entries(shards, &mut state, leaves).await;
    state
}

async fn measure_shared_links(
    shards: &ObjectShardStorage,
    state: &StateData,
    leaves: &[StoredObject],
) {
    let links = leaves.len();
    let children = leaves
        .iter()
        .map(|entry| entry.record.key().clone())
        .collect::<Vec<_>>();
    let offset = if links == 1 { 0 } else { 1 };
    let named = (offset..PARENTS)
        .step_by(16)
        .map(|index| record(index).key().clone())
        .collect::<Vec<_>>();
    let expected = (offset..PARENTS)
        .step_by(8)
        // Skip one group in sixteen so all 15 parent shards are sampled.
        .filter(|index| index / 8 % 16 != 15)
        .map(|index| linked_parent(index, &children).born_at(index.into()))
        .chain(leaves.iter().cloned())
        .collect::<Vec<_>>();
    for &budget in LOOKUP_BUDGETS_MIB {
        measure_checkpoint(
            shards,
            &format!("walk_{links}_links_{budget}_mib"),
            budget,
            validate_root_closures_sharded(shards, state, &named, &BTreeSet::new()),
        )
        .await;
        let keys = expected
            .iter()
            .map(|entry| entry.record.key().clone())
            .collect();
        let mutation = MetadataMutation::install_retained_objects(keys);
        let retained = mutation.retained_objects().cloned();
        let (output, result) = measure_checkpoint(
            shards,
            &format!("retain_{links}_links_{budget}_mib"),
            budget,
            apply_mutation(shards, state.clone(), mutation, retained, None),
        )
        .await;
        assert_eq!(
            result.objects_removed,
            state.base_objects.object_count as usize - expected.len()
        );
        let mut stored = Vec::new();
        for shard in &output.base_objects.objects {
            stored.extend(shards.read(shard).await.unwrap());
        }
        assert_eq!(stored, expected);
    }
}

/// Synthetic insertion preflight. Existing records do not enter the WAL.
async fn compare_existing(
    shards: &ObjectShardStorage,
    state: &StateData,
    records: &[ObjectRecord],
) -> Result<(), MetadataError> {
    for batch in records.chunks(OBJECT_LOOKUP_BATCH) {
        let found = lookup_insertions(shards, state, batch.iter())
            .await
            .into_entries()?;
        assert_eq!(found.len(), batch.len());
        assert!(
            found
                .iter()
                .all(|entry| matches!(entry, Some(RecordMatch::Equal)))
        );
    }
    Ok(())
}

/// Compare the same records in key order and round-robin shard order. A fresh
/// cache fits one parent shard, exposing any repeated reads as storage GETs.
async fn measure_checkpoint_order(
    storage: &Arc<dyn object_store::ObjectStore>,
    state: &StateData,
    leaves: &[StoredObject],
) {
    let reopen = || ObjectShardStorage::new(storage.clone(), "memory".into(), 8 * 1024 * 1024);
    let children = leaves
        .iter()
        .map(|leaf| leaf.record.key().clone())
        .collect::<Vec<_>>();
    for count in [3_u32, 4] {
        // Skip the two-block shard and use only parents with all 64 links.
        let bytes = state.base_objects.objects[1..=count as usize]
            .iter()
            .map(|shard| shard.encoded_bytes)
            .sum::<u64>();
        println!("parents_{count}_shards_bytes {bytes}");
        let widths: &[u32] = if count == 4 {
            &[48, 511, 512, 513, 1024, 1025]
        } else {
            &[48]
        };
        for &width in widths {
            // Cycle through shards first, then groups of eight in each block.
            // On each pass select the next long list, skipping the short list
            // at offset zero. Every width extends the same interleaved prefix.
            let interleaved = (0..width)
                .map(|slot| {
                    let shard = slot % count;
                    let row = slot / count;
                    let offset = (row % 64) * 8 + 1 + row / 64;
                    1024 + shard * 512 + offset
                })
                .collect::<Vec<_>>();
            let mut ordered = interleaved.clone();
            ordered.sort_unstable();
            assert!(ordered.windows(2).all(|pair| pair[0] < pair[1]));
            for (order, indices) in [("ordered", ordered), ("interleaved", interleaved)] {
                let mut case = format!("{order}_{count}_shards");
                if width != 48 {
                    case.push_str(&format!("_{width}_parents"));
                }
                let records = indices
                    .into_iter()
                    .map(|index| linked_parent(index, &children).record)
                    .collect::<Vec<_>>();
                let named = records
                    .iter()
                    .map(|record| record.key().clone())
                    .collect::<Vec<_>>();
                let shards = reopen();
                measure_checkpoint(
                    &shards,
                    &format!("walk_{case}"),
                    16,
                    validate_root_closures_sharded(&shards, state, &named, &BTreeSet::new()),
                )
                .await;
                let shards = reopen();
                measure_checkpoint(
                    &shards,
                    &format!("compare_{case}"),
                    16,
                    compare_existing(&shards, state, &records),
                )
                .await;
            }
        }
    }
}

#[tokio::test]
#[ignore = "run through benchmark run s3wal-checkpoint-memory"]
async fn benchmark_checkpoint_memory() {
    let storage: Arc<dyn object_store::ObjectStore> =
        Arc::new(object_store::memory::InMemory::new());
    let shards =
        ObjectShardStorage::new(storage.clone(), "memory".into(), DEFAULT_SHARD_CACHE_BYTES);
    for links in [1, 64] {
        witness_changes(&shards, links).await;
    }
    let leaves = (0..64)
        .map(|index| {
            let base = record(PARENTS + index);
            let mut id = vec![0xff; 128];
            id[127] = index as u8;
            let key = ObjectKey::new(base.key().namespace().clone(), id).unwrap();
            StoredObject::unvalidated(
                ObjectRecord::new(key, base.payload(), 4, Vec::new()).unwrap(),
            )
        })
        .collect::<Vec<_>>();
    let state = shared_checkpoint(&shards, &leaves).await;
    measure_shared_links(&shards, &state, &leaves[..1]).await;
    measure_shared_links(&shards, &state, &leaves).await;
    measure_checkpoint_order(&storage, &state, &leaves).await;
    crate::flush_repository_leases().await.unwrap();
    println!("memory_validated 1");
}
