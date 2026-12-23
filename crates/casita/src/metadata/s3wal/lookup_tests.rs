// Included in s3wal::tests to share the checkpoint fixtures.

#[tokio::test]
async fn closure_failures_follow_fifo_order_even_when_shards_are_read_out_of_order() {
    use crate::RetryDisposition;
    use crate::repository::RepositoryError;

    let storage = Arc::new(object_store::memory::InMemory::new());
    let shards = ObjectShardStorage::new(storage, "fifo".into(), 0);
    let mut state = StateData::empty().unwrap();
    let key = logical_key;
    let unavailable = encode_object_shard(&[StoredObject::unvalidated(logical_record(1))]).unwrap();
    append_object_shard_reference(
        Arc::make_mut(&mut state.base_objects),
        unavailable.reference,
    );
    let gap =
        encode_object_shard(&[3, 5].map(|index| StoredObject::unvalidated(logical_record(index))))
            .unwrap();
    shards.put(&gap).await.unwrap();
    append_object_shard_reference(Arc::make_mut(&mut state.base_objects), gap.reference);

    for (first, gets) in [(0, 0), (4, 2)] {
        shards.reset_stats();
        let error = validate_root_closures_sharded(
            &shards,
            &state,
            &[key(first), key(1)],
            &BTreeSet::new(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&error, MetadataError::MissingObject { missing, from: None } if missing == &key(first))
        );
        assert_eq!(
            RepositoryError::Metadata(error).retry_disposition(),
            RetryDisposition::Never
        );
        assert_eq!(shards.stats().get_requests, gets);
    }
    shards.reset_stats();
    let error =
        validate_root_closures_sharded(&shards, &state, &[key(1), key(0)], &BTreeSet::new())
            .await
            .unwrap_err();
    assert!(matches!(error, MetadataError::Backend(_)));
    assert_eq!(
        RepositoryError::Metadata(error).retry_disposition(),
        RetryDisposition::Unknown
    );
    assert_eq!(shards.stats().get_requests, 1);

    // Even after a hit, a known miss ends the request before shard 1.
    shards.reset_stats();
    let error = validate_root_closures_sharded(
        &shards,
        &state,
        &[key(5), key(0), key(1)],
        &BTreeSet::new(),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, MetadataError::MissingObject { missing, .. } if missing == key(0)));
    assert_eq!(shards.stats().get_requests, 1);

    // A failed fetch already affects the first key. Do not retry it
    // and risk reporting a later miss if the outage was transient.
    shards.reset_stats();
    let result = validate_root_closures_sharded(
        &shards,
        &state,
        &[key(1), key(4), key(5)],
        &BTreeSet::new(),
    )
    .await;
    assert!(matches!(result, Err(MetadataError::Backend(_))));
    assert_eq!(shards.stats().get_requests, 1);

    // Two parents claim the gap. The later unavailable child must not
    // obscure the first parent, even when a byte boundary splits the batch.
    for (index, child) in [(6, 4), (7, 4), (8, 1)] {
        let parent = ObjectRecord::new(
            key(index),
            logical_record(index).payload(),
            4,
            vec![key(child)],
        )
        .unwrap();
        let shard = encode_object_shard(&[StoredObject::unvalidated(parent)]).unwrap();
        shards.put(&shard).await.unwrap();
        append_object_shard_reference(Arc::make_mut(&mut state.base_objects), shard.reference);
    }
    for budget in [1, u64::MAX] {
        let named = [key(7), key(6), key(8)];
        let validated = BTreeSet::new();
        let result = LOOKUP_BUDGET_BYTES
            .scope(
                budget,
                validate_root_closures_sharded(&shards, &state, &named, &validated),
            )
            .await;
        assert!(
            matches!(result, Err(MetadataError::MissingObject { missing, from: Some(parent) })
            if missing == key(4) && parent == key(7))
        );
    }
}

#[tokio::test]
async fn decoded_groups_release_shared_links_before_the_next_shard() {
    let storage = Arc::new(object_store::memory::InMemory::new());
    let shards = ObjectShardStorage::new(storage, "shared-links".into(), 0);
    let mut state = StateData::empty().unwrap();
    let mut children = Vec::new();
    for index in 8..520 {
        let child = logical_record(index);
        children.push(child.key().clone());
        state.objects.insert(child.key().clone(), child);
    }
    let mut parents = Vec::new();
    for index in 0..8 {
        let base = logical_record(index);
        parents.push(base.key().clone());
        let parent =
            ObjectRecord::new(base.key().clone(), base.payload(), 4, children.clone()).unwrap();
        let shard = encode_object_shard(&[StoredObject::unvalidated(parent)]).unwrap();
        shards.put(&shard).await.unwrap();
        append_object_shard_reference(Arc::make_mut(&mut state.base_objects), shard.reference);
    }

    let bytes = state.base_objects.objects[0].encoded_bytes;
    let mut tracker = DecodedRecordTracker::default();
    for (budget, peak) in [(bytes - 1, 1), (2 * bytes, 2)] {
        shards.reset_stats();
        tracker
            .measure(
                budget,
                validate_root_closures_sharded(&shards, &state, &parents, &BTreeSet::new()),
            )
            .await
            .unwrap();
        assert_eq!(shards.stats().get_requests, 8);
        assert_eq!(tracker.peak(), peak);
        assert_eq!(tracker.peak_links(), peak * children.len());
    }

    // Omit the children. Collection must check the first group before
    // fetching the rest of this page, even when its first shard is oversized.
    let mutation = MetadataMutation::install_retained_objects(parents.into_iter().collect());
    let retained = mutation.retained_objects().unwrap();
    shards.reset_stats();
    let result = tracker
        .measure(
            bytes - 1,
            collect_sparse_retained_shards(&shards, &state, retained.as_ref()),
        )
        .await;
    assert!(matches!(result, Err(MetadataError::InvalidRetainedSet(_))));
    assert_eq!(shards.stats().get_requests, 1);
    assert_eq!(tracker.peak(), 1);
}

#[test]
fn object_lookup_budget_charges_each_unshadowed_shard_once_per_group() {
    let mut state = StateData::empty().unwrap();
    let shards = (1..=3)
        .map(|start| {
            let entries = [start * 10, start * 10 + 1]
                .map(|index| StoredObject::unvalidated(logical_record(index)));
            encode_object_shard(&entries).unwrap().reference
        })
        .collect::<Vec<_>>();
    let first = shards[0].encoded_bytes;
    let both = first + shards[1].encoded_bytes;
    state.base_objects = Arc::new(StateShardMap {
        objects: shards,
        object_count: 6,
        ..StateShardMap::default()
    });
    let shadow = logical_record(30);
    state.objects.insert(shadow.key().clone(), shadow);

    // Missing and shadowed keys may precede or follow an oversized shard.
    let keys = [0, 30, 10, 11, 11, 30, 15, 20, 10, 21, 31]
        .map(|index| logical_record(index).key().clone());
    let prefix = |max_shard_bytes| {
        ObjectLookupBudget {
            max_shard_bytes,
            ..ObjectLookupBudget::STANDARD
        }
        .group(&state, keys.iter())
        .count()
    };
    assert_eq!(prefix(first - 1), 7);
    assert_eq!(prefix(first), 7);
    assert_eq!(prefix(both - 1), 7);
    assert_eq!(prefix(both), 10);
    assert_eq!(prefix(u64::MAX), keys.len());
}

#[test]
fn object_lookup_budget_caps_even_missing_keys() {
    let state = StateData::empty().unwrap();
    let record = logical_record(0);
    let keys = std::iter::repeat(record.key());
    assert_eq!(
        ObjectLookupBudget::STANDARD
            .group(&state, keys.clone())
            .count(),
        512
    );
    assert_eq!(
        ObjectLookupBudget::COLLECTION.group(&state, keys).count(),
        1024
    );
}

async fn malformed_checkpoint(directory: &tempfile::TempDir) -> S3WalSnapshot {
    let storage =
        Arc::new(object_store::local::LocalFileSystem::new_with_prefix(directory.path()).unwrap());
    let shards = ObjectShardStorage::new(storage, "malformed".into(), DEFAULT_SHARD_CACHE_BYTES);
    let invalid = logical_record(3).with_repeated_link(logical_key(9));
    let entries = [logical_record(1), invalid, logical_record(5)].map(StoredObject::unvalidated);
    let encoded = encode_object_shard(&entries).unwrap();
    shards.put(&encoded).await.unwrap();
    let mut state = StateData::empty().unwrap();
    append_object_shard_reference(Arc::make_mut(&mut state.base_objects), encoded.reference);
    S3WalSnapshot {
        state: Arc::new(state),
        shards,
    }
}

#[tokio::test]
async fn recording_a_witness_checks_the_selected_record_without_naming_a_root() {
    let directory = tempfile::tempdir().unwrap();
    let snapshot = malformed_checkpoint(&directory).await;
    let state = snapshot.state.as_ref();
    let key = &logical_key(3);
    let keys = std::slice::from_ref(key);
    assert_eq!(snapshot.validated_closures(keys).await.unwrap(), [false]);
    let mut mutation = MetadataMutation::new();
    mutation.mark_validated_closures([key.clone()]);
    let mut delta = StateDelta::for_mutation(state.revision, &mutation);
    assert!(matches!(
        apply_mutation(
            &snapshot.shards,
            state.clone(),
            mutation,
            None,
            Some(&mut delta)
        )
        .await,
        Err(MetadataError::Corruption(_))
    ));
    assert!(delta.validated.is_empty());
}

#[tokio::test]
async fn missing_witness_precedes_a_later_malformed_record() {
    let directory = tempfile::tempdir().unwrap();
    let snapshot = malformed_checkpoint(&directory).await;
    let keys = [1, 2, 3].map(logical_key);
    let mut mutation = MetadataMutation::new();
    mutation.mark_validated_closures(keys.clone());
    let result = apply_mutation(
        &snapshot.shards,
        snapshot.state.as_ref().clone(),
        mutation,
        None,
        None,
    )
    .await;
    assert!(
        matches!(result, Err(MetadataError::MissingObject { missing: key, from: None }) if key == keys[1])
    );

    let mut state = snapshot.state.as_ref().clone();
    let mut delta = StateDelta::for_mutation(state.revision, &MetadataMutation::new());
    delta.revision = fresh_revision(Some(state.revision)).unwrap();
    delta.validated = keys.to_vec();
    assert!(matches!(
        apply_delta(&snapshot.shards, &mut state, &delta).await,
        Err(MetadataError::Corruption(message))
            if message == format!("s3wal delta validates missing object {}", keys[1])
    ));
}

#[tokio::test]
async fn replaying_a_witness_checks_the_selected_record_without_naming_a_root() {
    let directory = tempfile::tempdir().unwrap();
    let snapshot = malformed_checkpoint(&directory).await;
    let mut state = snapshot.state.as_ref().clone();
    let mut delta = StateDelta::for_mutation(state.revision, &MetadataMutation::new());
    delta.revision = fresh_revision(Some(state.revision)).unwrap();
    delta.validated.push(logical_key(3));
    assert!(matches!(
        apply_delta(&snapshot.shards, &mut state, &delta).await,
        Err(MetadataError::Corruption(_))
    ));
    assert!(state.validated.is_empty());
    assert_eq!(state.revision, delta.expected);
}

#[tokio::test]
async fn closure_reports_the_first_failure_within_one_block() {
    let directory = tempfile::tempdir().unwrap();
    let snapshot = malformed_checkpoint(&directory).await;
    let walk = async |indices: [u32; 2]| {
        validate_root_closures_sharded(
            &snapshot.shards,
            &snapshot.state,
            &indices.map(logical_key),
            &BTreeSet::new(),
        )
        .await
    };
    assert!(matches!(
        walk([4, 3]).await,
        Err(MetadataError::MissingObject { missing, from: None }) if missing == logical_key(4)
    ));
    assert!(matches!(
        walk([3, 4]).await,
        Err(MetadataError::Corruption(_))
    ));
}

#[tokio::test]
async fn cached_gap_precedes_a_failed_refresh_of_a_later_record() {
    let directory = tempfile::tempdir().unwrap();
    let snapshot = malformed_checkpoint(&directory).await;
    directory.close().unwrap();
    let result = validate_root_closures_sharded(
        &snapshot.shards,
        &snapshot.state,
        &[1, 2, 3].map(logical_key),
        &BTreeSet::new(),
    )
    .await;
    assert!(matches!(
        result,
        Err(MetadataError::MissingObject { missing, from: None }) if missing == logical_key(2)
    ));
    assert_eq!(snapshot.shards.stats().get_requests, 1);
}

#[tokio::test]
async fn corrupt_fetch_precedes_a_gap_in_the_same_shard() {
    let storage = Arc::new(object_store::memory::InMemory::new());
    let shards = ObjectShardStorage::new(storage, "corrupt".into(), DEFAULT_SHARD_CACHE_BYTES);
    let entries = [1, 3].map(|index| StoredObject::unvalidated(logical_record(index)));
    let encoded = encode_object_shard(&entries).unwrap();
    shards
        .put(&shards.damage_cached_birth(&encoded))
        .await
        .unwrap();
    let mut state = StateData::empty().unwrap();
    append_object_shard_reference(Arc::make_mut(&mut state.base_objects), encoded.reference);
    let result = validate_root_closures_sharded(
        &shards,
        &state,
        &[1, 2, 3].map(logical_key),
        &BTreeSet::new(),
    )
    .await;
    assert!(matches!(
        result, Err(MetadataError::Corruption(message))
            if message.ends_with("invalid logical object shard")
    ));
    assert_eq!(shards.stats().get_requests, 1);
}

#[tokio::test]
async fn scattered_lookup_consumes_a_resident_high_key_before_lower_groups() {
    let storage = Arc::new(object_store::memory::InMemory::new());
    let mut state = StateData::empty().unwrap();
    let high = encode_object_shard(&[StoredObject::unvalidated(logical_record(7))]).unwrap();
    let shards = ObjectShardStorage::new(storage, "scattered".into(), high.bytes.len());
    for index in [1, 3, 5] {
        let shard =
            encode_object_shard(&[StoredObject::unvalidated(logical_record(index))]).unwrap();
        if index != 5 {
            shards.put(&shard).await.unwrap();
        }
        append_object_shard_reference(Arc::make_mut(&mut state.base_objects), shard.reference);
    }
    // Only the high shard fits. A low-key fetch would evict it.
    shards.put(&high).await.unwrap();
    append_object_shard_reference(Arc::make_mut(&mut state.base_objects), high.reference);
    LOOKUP_BUDGET_BYTES
        .scope(1, async {
            for indices in [[3, 7, 1], [2, 7, 5]] {
                // Seed the last group before each interleaved lookup.
                shards
                    .lookup::<ObjectRecord>(&state.base_objects, &logical_key(7))
                    .await
                    .unwrap();
                shards.reset_stats();
                let keys = indices.map(logical_key);
                let batch = lookup_scattered(
                    &shards,
                    &state,
                    &keys.each_ref(),
                    MissingKeyPolicy::Stop,
                    |_, record: ObjectRecord| record,
                )
                .await;
                let entries = batch.into_entries().unwrap();
                if indices[0] == 2 {
                    // The gap precedes the unavailable shard in input order.
                    assert_eq!(entries, [None]);
                    assert_eq!(shards.stats().get_requests, 1);
                } else {
                    assert_eq!(entries, indices.map(|index| Some(logical_record(index))));
                    assert_eq!(shards.stats().get_requests, 2);
                }
                assert_eq!(shards.stats().cache_hits, 1);
            }
        })
        .await;
}

#[tokio::test]
async fn scattered_walk_stops_at_a_gap_but_checks_earlier_fifo_slots() {
    let storage = Arc::new(object_store::memory::InMemory::new());
    let shards = ObjectShardStorage::new(storage, "gaps".into(), 0);
    let mut state = StateData::empty().unwrap();
    // The final shard is unavailable. Key 2 is inside the first range.
    for indexes in [&[1, 3][..], &[5], &[7], &[9]] {
        let entries = indexes
            .iter()
            .map(|&index| StoredObject::unvalidated(logical_record(index)))
            .collect::<Vec<_>>();
        let shard = encode_object_shard(&entries).unwrap();
        if indexes[0] != 9 {
            shards.put(&shard).await.unwrap();
        }
        append_object_shard_reference(Arc::make_mut(&mut state.base_objects), shard.reference);
    }
    LOOKUP_BUDGET_BYTES
        .scope(1, async {
            for (order, gets) in [([2, 7, 5], 1), ([7, 2, 5], 2)] {
                shards.reset_stats();
                let result = validate_root_closures_sharded(
                    &shards,
                    &state,
                    &order.map(logical_key),
                    &BTreeSet::new(),
                )
                .await;
                assert!(
                    matches!(result, Err(MetadataError::MissingObject { missing, from: None })
                if missing == logical_key(2))
                );
                assert_eq!(shards.stats().get_requests, gets);
            }
            shards.reset_stats();
            let result = validate_root_closures_sharded(
                &shards,
                &state,
                &[9, 2, 5].map(logical_key),
                &BTreeSet::new(),
            )
            .await;
            assert!(matches!(result, Err(MetadataError::Backend(_))));
            assert_eq!(shards.stats().get_requests, 2);

            // An absent insertion candidate must not suppress comparisons.
            shards.reset_stats();
            let records = [2, 7, 5].map(logical_record);
            let entries = lookup_insertions(&shards, &state, records.iter())
                .await
                .into_entries()
                .unwrap();
            assert!(matches!(
                entries.as_slice(),
                [None, Some(RecordMatch::Equal), Some(RecordMatch::Equal)]
            ));
            assert_eq!(shards.stats().get_requests, 3);

            // Visit an unavailable shard first in key order, then observe
            // an earlier FIFO gap. The error must not survive the shorter prefix.
            let later = encode_object_shard(
                &[11, 13].map(|index| StoredObject::unvalidated(logical_record(index))),
            )
            .unwrap();
            shards.put(&later).await.unwrap();
            append_object_shard_reference(Arc::make_mut(&mut state.base_objects), later.reference);
            shards.reset_stats();
            let keys = [12, 9].map(logical_key);
            let batch = lookup_scattered(
                &shards,
                &state,
                &keys.each_ref(),
                MissingKeyPolicy::Stop,
                |_, record: ObjectRecord| record,
            )
            .await;
            assert!(matches!(batch.into_entries().unwrap().as_slice(), [None]));
            assert_eq!(shards.stats().get_requests, 2);
        })
        .await;
}

#[tokio::test]
async fn sparse_collection_reports_a_gap_before_a_later_shard_error() {
    let directory = tempfile::tempdir().unwrap();
    let snapshot = malformed_checkpoint(&directory).await;
    let mut state = snapshot.state.as_ref().clone();
    let unavailable = encode_object_shard(&[StoredObject::unvalidated(logical_record(7))]).unwrap();
    append_object_shard_reference(
        Arc::make_mut(&mut state.base_objects),
        unavailable.reference,
    );

    // Key 2 is a gap inside the malformed block. Key 6 is outside both shards.
    for missing in [2, 6] {
        snapshot.shards.reset_stats();
        let keys = [missing, missing + 1].map(logical_key);
        let mutation = MetadataMutation::install_retained_objects(keys.into());
        let retained = mutation.retained_objects().unwrap();
        let result =
            collect_sparse_retained_shards(&snapshot.shards, &state, retained.as_ref()).await;
        assert!(matches!(
            result,
            Err(MetadataError::InvalidRetainedSet(message))
                if message == format!("unknown retained key {}", logical_key(missing))
        ));
        if missing == 6 {
            assert_eq!(snapshot.shards.stats().get_requests, 0);
        }
    }
}

#[tokio::test]
async fn batch_state_lookup_matches_point_lookup_with_overlay_and_births() {
    let storage = Arc::new(object_store::memory::InMemory::new());
    let shards = ObjectShardStorage::new(storage, "batch-state".into(), 0);
    let entries = vec![
        StoredObject::unvalidated(logical_record(1)).born_at(7),
        StoredObject::unvalidated(logical_record(2))
            .witnessed()
            .born_at(9),
    ];
    let encoded = encode_object_shard(&entries).unwrap();
    shards.put(&encoded).await.unwrap();
    let mut state = StateData::empty().unwrap();
    state.base_objects = Arc::new(StateShardMap {
        objects: vec![encoded.reference],
        object_count: 2,
        validated_count: 1,
        ..StateShardMap::default()
    });
    state.validated.insert(logical_record(1).key().clone());
    // Shadow a shard record, and include an overlay-only key.
    for index in [2, 3] {
        let record = logical_record(index);
        state.birth_generations.insert(record.key().clone(), 13);
        state.objects.insert(record.key().clone(), record);
    }
    let keys = [3, 0, 2, 1, 1, 4].map(|index| logical_record(index).key().clone());
    let batch = lookup_state_objects::<StoredObject>(&shards, &state, &keys.each_ref())
        .await
        .into_entries()
        .unwrap();
    for (key, found) in keys.iter().zip(&batch) {
        assert_eq!(
            *found,
            lookup_state_object(&shards, &state, key).await.unwrap()
        );
    }
    assert_eq!(
        batch[2],
        Some(StoredObject::unvalidated(logical_record(2)).born_at(13))
    );
    assert_eq!(
        batch[3],
        Some(
            StoredObject::unvalidated(logical_record(1))
                .witnessed()
                .born_at(7)
        )
    );
    assert_eq!(shards.stats().get_requests, 3); // One batch, two point reads.
}

#[tokio::test]
async fn closure_batches_bound_checkpoint_reads_and_preserve_first_parent() {
    let storage = Arc::new(object_store::memory::InMemory::new());
    let shards = ObjectShardStorage::new(storage, "wide".into(), 0);
    let key = |index| logical_record(index).key().clone();
    let limit = OBJECT_LOOKUP_BATCH as u32;
    let entries = (0..=limit)
        .map(|index| StoredObject::unvalidated(logical_record(index)))
        .collect::<Vec<_>>();
    let encoded = encode_object_shard(&entries).unwrap();
    shards.put(&encoded).await.unwrap();
    let mut state = StateData::empty().unwrap();
    state.base_objects = Arc::new(StateShardMap {
        objects: vec![encoded.reference],
        object_count: entries.len() as u64,
        ..StateShardMap::default()
    });

    for width in [limit - 1, limit, limit + 1] {
        let mut named = (0..width).map(key).collect::<Vec<_>>();
        named.push(key(0));
        let reads = || shards.stats().get_requests;
        let batches = u64::from(width.div_ceil(limit));
        let snapshot = S3WalSnapshot {
            state: Arc::new(state.clone()),
            shards: shards.clone(),
        };
        let keys = &named[..width as usize];
        let before = reads();
        let records = snapshot.object_batch(keys).await.unwrap();
        assert!(
            records
                .iter()
                .zip(keys)
                .all(|(record, key)| record.as_ref().unwrap().key() == key)
        );
        assert_eq!(records.len(), keys.len());
        assert_eq!(reads() - before, batches);
        let before = reads();
        assert_eq!(
            snapshot.validated_closures(keys).await.unwrap(),
            vec![false; keys.len()]
        );
        assert_eq!(reads() - before, batches);
        let before = reads();
        validate_root_closures_sharded(&shards, &state, &named, &BTreeSet::new())
            .await
            .unwrap();
        assert_eq!(reads() - before, batches);

        let mut mutation = MetadataMutation::new();
        mutation.mark_validated_closures(named);
        let mut delta = StateDelta {
            expected: state.revision,
            revision: fresh_revision(Some(state.revision)).unwrap(),
            objects: Vec::new(),
            roots: Vec::new(),
            validated: Vec::new(),
            payload_catalog: None,
        };
        let before = reads();
        let (committed, _) =
            apply_mutation(&shards, state.clone(), mutation, None, Some(&mut delta))
                .await
                .unwrap();
        assert_eq!(reads() - before, batches);
        assert_eq!(delta.validated.len(), width as usize);
        let mut replayed = state.clone();
        let before = reads();
        apply_delta(&shards, &mut replayed, &delta).await.unwrap();
        assert_eq!(reads() - before, batches);
        assert_eq!(replayed.validated, committed.validated);
    }

    // Parents on opposite sides of the batch boundary share a missing child.
    let missing = key(limit + 3);
    for index in [limit + 1, limit + 2] {
        let record = ObjectRecord::new(
            key(index),
            logical_record(index).payload(),
            4,
            vec![missing.clone()],
        )
        .unwrap();
        state.birth_generations.insert(key(index), 1);
        state.objects.insert(key(index), record);
    }
    let mut named = (0..limit - 1).map(key).collect::<Vec<_>>();
    named.extend([key(limit + 2), key(limit + 1)]);
    assert!(matches!(
        validate_root_closures_sharded(&shards, &state, &named, &BTreeSet::new()).await,
        Err(MetadataError::MissingObject { missing: child, from: Some(parent) })
            if child == missing && parent == key(limit + 2)
    ));
}

#[tokio::test]
async fn closure_witnesses_for_checkpointed_objects_read_each_shard_once() {
    let storage = Arc::new(object_store::memory::InMemory::new());
    let mut entries = (0..6)
        .map(|index| StoredObject::unvalidated(logical_record(index)))
        .collect::<Vec<_>>();
    entries[2].witness = ClosureWitness::Recorded;
    let encoded = encode_object_shard(&entries).unwrap();
    let checkpointed = async |name: &str| {
        // No shard cache, so every lookup of the shard is a storage read.
        let shards = ObjectShardStorage::new(storage.clone(), name.into(), 0);
        shards.put(&encoded).await.unwrap();
        let mut state = StateData::empty().unwrap();
        state.base_objects = Arc::new(StateShardMap {
            objects: vec![encoded.reference.clone()],
            object_count: 6,
            validated_count: 1,
            ..StateShardMap::default()
        });
        (shards, state)
    };
    let key = |index| logical_record(index).key().clone();
    // Two unvalidated records, one already witnessed in the shard, and one
    // witnessed only in the overlay.
    let validated = [0, 1, 2, 4].map(key);
    let expected = [0, 1, 4].map(key).into_iter().collect::<BTreeSet<_>>();

    let (shards, mut state) = checkpointed("delta").await;
    state.validated.insert(key(4));
    let delta = StateDelta {
        expected: state.revision,
        revision: fresh_revision(Some(state.revision)).unwrap(),
        objects: Vec::new(),
        roots: vec![RootChange::Set {
            name: RootName::try_from("current").unwrap(),
            target: key(1),
        }],
        validated: validated.to_vec(),
        payload_catalog: None,
    };
    apply_delta(&shards, &mut state, &delta).await.unwrap();
    assert_eq!(state.validated, expected);
    assert_eq!(shards.stats().get_requests, 1);

    let (shards, mut state) = checkpointed("mutation").await;
    state.validated.insert(key(4));
    let mut mutation = MetadataMutation::new();
    mutation.mark_validated_closures(validated.clone());
    // Names are in reverse key order and two name the same object.
    for (name, index) in [("a", 1), ("b", 1), ("c", 0)] {
        mutation.set_root(RootName::try_from(name).unwrap(), key(index));
    }
    let mut recorded = StateDelta {
        expected: state.revision,
        revision: fresh_revision(Some(state.revision)).unwrap(),
        objects: Vec::new(),
        roots: Vec::new(),
        validated: Vec::new(),
        payload_catalog: None,
    };
    let (state, _) = apply_mutation(&shards, state, mutation, None, Some(&mut recorded))
        .await
        .unwrap();
    assert_eq!(state.validated, expected);
    // Only witnesses that are new to the state enter its delta.
    assert_eq!(recorded.validated, [0, 1].map(key));
    assert_eq!(shards.stats().get_requests, 1);

    // A witness for a key in neither the shard nor the overlay is rejected.
    let (shards, mut state) = checkpointed("missing").await;
    let mut mutation = MetadataMutation::new();
    mutation.mark_validated_closures([key(0), key(1_000)]);
    assert!(matches!(
        apply_mutation(&shards, state.clone(), mutation, None, None).await,
        Err(MetadataError::MissingObject { missing, .. }) if missing == key(1_000)
    ));
    let delta = StateDelta {
        expected: state.revision,
        revision: fresh_revision(Some(state.revision)).unwrap(),
        objects: Vec::new(),
        roots: Vec::new(),
        validated: vec![key(0), key(1_000)],
        payload_catalog: None,
    };
    assert!(matches!(
        apply_delta(&shards, &mut state, &delta).await,
        Err(MetadataError::Corruption(message)) if message.contains("validates missing")
    ));
}

#[tokio::test]
async fn delta_batch_preserves_duplicate_immutable_conflicts() {
    let storage = Arc::new(object_store::memory::InMemory::new());
    let shards = ObjectShardStorage::new(storage, "duplicates".into(), 0);
    let record = logical_record(1);
    let conflicting =
        ObjectRecord::new(record.key().clone(), record.payload(), 99, Vec::new()).unwrap();
    for checkpointed in [false, true] {
        for second in [record.clone(), conflicting.clone()] {
            let mut state = StateData::empty().unwrap();
            if checkpointed {
                let encoded = encode_object_shard(&[
                    StoredObject::unvalidated(logical_record(0)),
                    StoredObject::unvalidated(logical_record(2)),
                ])
                .unwrap();
                shards.put(&encoded).await.unwrap();
                state.base_objects = Arc::new(StateShardMap {
                    objects: vec![encoded.reference],
                    object_count: 2,
                    ..StateShardMap::default()
                });
            }
            let delta = StateDelta {
                expected: state.revision,
                revision: fresh_revision(Some(state.revision)).unwrap(),
                objects: vec![record.clone(), second.clone()],
                roots: Vec::new(),
                validated: Vec::new(),
                payload_catalog: None,
            };
            let result = apply_delta(&shards, &mut state, &delta).await;
            if second == record {
                result.unwrap();
                assert_eq!(state.objects.len(), 1);
            } else {
                assert!(matches!(result, Err(MetadataError::Corruption(message))
                    if message.contains("changes immutable object")));
            }
        }
    }
}

#[tokio::test]
async fn mutation_and_replay_agree_on_root_changes_and_object_births() {
    let storage = Arc::new(object_store::memory::InMemory::new());
    let shards = ObjectShardStorage::new(storage, "roots".into(), 0);
    let mut state = StateData::empty().unwrap();
    let first = verified_blob(b"first").await;
    let second = verified_blob(b"second").await;
    let name = RootName::try_from("current").unwrap();
    let mut replayed = state.clone();
    for (target, changed) in [
        (Some(&first), 1),
        (Some(&first), 0),
        (Some(&second), 1),
        (None, 1),
        (None, 0),
    ] {
        let mut mutation = MetadataMutation::new();
        if let Some(object) = target {
            mutation
                .add_object(object.clone())
                .set_root(name.clone(), object.record().key().clone());
        } else {
            mutation.remove_root(name.clone());
        }
        let mut delta = StateDelta::for_mutation(state.revision, &mutation);
        let (next, result) = apply_mutation(&shards, state, mutation, None, Some(&mut delta))
            .await
            .unwrap();
        delta.revision = result.revision;
        apply_delta(&shards, &mut replayed, &delta).await.unwrap();
        assert_eq!(result.roots_changed, changed);
        assert_eq!(next.root_count, u64::from(target.is_some()));
        assert_eq!(next.root_count, replayed.root_count);
        assert_eq!(next.roots, replayed.roots);
        assert_eq!(next.birth_generations, replayed.birth_generations);
        state = next;
    }
    assert_eq!(state.birth_generations[first.record().key()], 1);
    assert_eq!(state.birth_generations[second.record().key()], 3);
}

#[tokio::test]
async fn immutable_conflict_precedes_an_unavailable_shard() {
    let storage = Arc::new(object_store::memory::InMemory::new());
    let shards = ObjectShardStorage::new(storage, "conflict".into(), 0);
    let mut objects = [
        verified_blob(b"first").await,
        verified_blob(b"second").await,
    ];
    objects.sort_by(|a, b| a.record().key().cmp(b.record().key()));
    let [unavailable, changed] = objects;
    let mut state = StateData::empty().unwrap();
    let record = changed.record();
    let key = record.key().clone();
    let conflict = ObjectRecord::new(
        key.clone(),
        record.payload(),
        record.payload_size() + 1,
        Vec::new(),
    )
    .unwrap();
    let absent =
        encode_object_shard(&[StoredObject::unvalidated(unavailable.record().clone())]).unwrap();
    let present = encode_object_shard(&[StoredObject::unvalidated(conflict)]).unwrap();
    shards.put(&present).await.unwrap();
    let map = Arc::make_mut(&mut state.base_objects);
    append_object_shard_reference(map, absent.reference);
    append_object_shard_reference(map, present.reference);
    let mut delta = StateDelta::for_mutation(state.revision, &MetadataMutation::new());
    delta.revision = fresh_revision(Some(state.revision)).unwrap();
    delta.objects = vec![record.clone(), unavailable.record().clone()];
    let result = apply_delta(&shards, &mut state, &delta).await;
    assert!(matches!(result, Err(MetadataError::Corruption(message))
        if message == format!("s3wal delta changes immutable object {key}")));

    let result = LOOKUP_BUDGET_BYTES
        .scope(
            1,
            insert_mutation_objects(&shards, &mut state, vec![changed, unavailable], None),
        )
        .await;
    assert!(matches!(result, Err(MetadataError::ImmutableConflict(found)) if found == key));
}

#[tokio::test]
async fn prefetched_shard_records_decide_immutable_conflicts() {
    let storage = Arc::new(object_store::memory::InMemory::new());
    let shards = ObjectShardStorage::new(storage, "shard-conflicts".into(), 0);
    let checkpointed = async |records: &[ObjectRecord]| {
        let entries = records
            .iter()
            .map(|record| StoredObject::unvalidated(record.clone()))
            .collect::<Vec<_>>();
        let encoded = encode_object_shard(&entries).unwrap();
        shards.put(&encoded).await.unwrap();
        let mut state = StateData::empty().unwrap();
        state.base_objects = Arc::new(StateShardMap {
            objects: vec![encoded.reference],
            object_count: records.len() as u64,
            ..StateShardMap::default()
        });
        state
    };

    // Deltas: a repeat of the stored record is idempotent, and a changed
    // record conflicts whether or not a matching copy precedes it.
    let stored = logical_record(1);
    let changed =
        ObjectRecord::new(stored.key().clone(), stored.payload(), 99, Vec::new()).unwrap();
    for (objects, conflicts) in [
        (vec![stored.clone()], false),
        (vec![changed.clone()], true),
        (vec![stored.clone(), changed.clone()], true),
    ] {
        let mut state = checkpointed(&[logical_record(0), stored.clone()]).await;
        let delta = StateDelta {
            expected: state.revision,
            revision: fresh_revision(Some(state.revision)).unwrap(),
            objects,
            roots: Vec::new(),
            validated: Vec::new(),
            payload_catalog: None,
        };
        let result = apply_delta(&shards, &mut state, &delta).await;
        if conflicts {
            assert!(matches!(result, Err(MetadataError::Corruption(message))
                if message.contains("changes immutable object")));
        } else {
            result.unwrap();
            assert!(state.objects.is_empty());
        }
    }

    // Mutations: the same object republished is a no-op, and one whose
    // checkpointed record differs is rejected.
    let object = verified_blob(b"checkpointed conflict object").await;
    let record = object.record().clone();
    let altered = ObjectRecord::new(
        record.key().clone(),
        record.payload(),
        record.payload_size() + 1,
        Vec::new(),
    )
    .unwrap();
    for (stored, conflicts) in [(record.clone(), false), (altered, true)] {
        let state = checkpointed(&[stored]).await;
        let mut mutation = MetadataMutation::new();
        mutation
            .add_object(object.clone())
            .add_object(object.clone());
        let result = apply_mutation(&shards, state, mutation, None, None).await;
        if conflicts {
            assert!(matches!(result, Err(MetadataError::ImmutableConflict(key))
                if key == *record.key()));
        } else {
            let (state, result) = result.unwrap();
            assert_eq!(result.objects_inserted, 0);
            assert!(state.objects.is_empty());
        }
    }
}

#[tokio::test]
async fn root_closure_walks_read_each_frontier_of_checkpointed_objects_once() {
    let storage = Arc::new(object_store::memory::InMemory::new());
    let linked = |index: u32, links: &[u32]| {
        let record = logical_record(index);
        let links = links
            .iter()
            .map(|link| logical_record(*link).key().clone())
            .collect();
        ObjectRecord::new(record.key().clone(), record.payload(), 4, links).unwrap()
    };
    // 10 links to 11 and 12, 11 to 13, and 14 to the absent 99; 15 is
    // witnessed, so the walk never reads past it to the absent 98.
    let entries = [
        StoredObject::unvalidated(linked(10, &[11, 12])),
        StoredObject::unvalidated(linked(11, &[13])),
        StoredObject::unvalidated(linked(12, &[])),
        StoredObject::unvalidated(linked(13, &[])),
        StoredObject::unvalidated(linked(14, &[99])),
        StoredObject::unvalidated(linked(15, &[98])).witnessed(),
    ];
    let encoded = encode_object_shard(&entries).unwrap();
    let checkpointed = async |name: &str| {
        let shards = ObjectShardStorage::new(storage.clone(), name.into(), 0);
        shards.put(&encoded).await.unwrap();
        let mut state = StateData::empty().unwrap();
        state.base_objects = Arc::new(StateShardMap {
            objects: vec![encoded.reference.clone()],
            object_count: entries.len() as u64,
            validated_count: 1,
            ..StateShardMap::default()
        });
        (shards, state)
    };
    let key = |index| logical_record(index).key().clone();

    // Frontiers {10, 15}, {11, 12}, {13}: one shard read each, where one
    // read per key took five.
    let (shards, state) = checkpointed("complete").await;
    validate_root_closures_sharded(&shards, &state, &[key(10), key(15)], &BTreeSet::new())
        .await
        .unwrap();
    assert_eq!(shards.stats().get_requests, 3);

    // A key validated by this commit settles its subgraph unread.
    let (shards, state) = checkpointed("settled").await;
    validate_root_closures_sharded(&shards, &state, &[key(14)], &BTreeSet::from([key(14)]))
        .await
        .unwrap();
    assert_eq!(shards.stats().get_requests, 1);

    // The absent link is reported with its parent, and a named target
    // missing from the state has none.
    let (shards, state) = checkpointed("missing").await;
    for (named, missing, from) in [
        (vec![key(10), key(14)], key(99), Some(key(14))),
        (vec![key(10), key(97)], key(97), None),
    ] {
        match validate_root_closures_sharded(&shards, &state, &named, &BTreeSet::new()).await {
            Err(MetadataError::MissingObject {
                missing: reported,
                from: parent,
            }) => {
                assert_eq!(reported, missing);
                assert_eq!(parent, from);
            }
            other => panic!("expected a missing object, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn wide_batches_choose_the_first_error_in_input_order() {
    let directory = tempfile::tempdir().unwrap();
    let mut snapshot = malformed_checkpoint(&directory).await;
    let state = Arc::make_mut(&mut snapshot.state);
    let unavailable = encode_object_shard(&[StoredObject::unvalidated(logical_record(7))]).unwrap();
    append_object_shard_reference(
        Arc::make_mut(&mut state.base_objects),
        unavailable.reference,
    );

    let mut keys = vec![logical_key(7)];
    keys.extend(vec![logical_key(3); OBJECT_LOOKUP_BATCH]);
    assert!(matches!(
        snapshot.object_batch(&keys).await,
        Err(MetadataError::Backend(_))
    ));
    keys.reverse();
    assert!(matches!(
        snapshot.witnessed_object_batch(&keys).await,
        Err(MetadataError::Corruption(_))
    ));
}

#[tokio::test]
async fn wide_batches_read_each_shard_once_per_key_range() {
    let storage = Arc::new(object_store::memory::InMemory::new());
    let shards = ObjectShardStorage::new(storage, "ordered".into(), 1 << 20);
    let mut references = Vec::new();
    for range in [0..1_024, 1_024..2_048] {
        let entries = range
            .map(|index| StoredObject::unvalidated(logical_record(index)))
            .collect::<Vec<_>>();
        let encoded = encode_object_shard(&entries).unwrap();
        shards.put(&encoded).await.unwrap();
        references.push(encoded.reference);
    }
    let mut state = StateData::empty().unwrap();
    state.base_objects = Arc::new(StateShardMap {
        objects: references,
        object_count: 2_048,
        ..StateShardMap::default()
    });
    let snapshot = S3WalSnapshot {
        state: Arc::new(state),
        shards: shards.clone(),
    };
    // Alternating shards: in caller order, both lookup batches would read
    // both shards.
    let indexes = (0..512)
        .flat_map(|index| [index, 1_024 + index])
        .collect::<Vec<_>>();
    let keys = indexes
        .iter()
        .map(|index| logical_record(*index).key().clone())
        .collect::<Vec<_>>();
    let accesses = || {
        let stats = shards.stats();
        stats.cache_hits + stats.get_requests
    };
    // With both ends warm, keep the full low shard group intact even
    // when the high group is one key short.
    for count in [1023, 1024] {
        let before = accesses();
        assert_eq!(
            snapshot.validated_closures(&keys[..count]).await.unwrap(),
            vec![false; count]
        );
        assert_eq!(accesses() - before, 2);
    }
    let before = accesses();
    let witnessed = snapshot.witnessed_object_batch(&keys).await.unwrap();
    assert_eq!(accesses() - before, 2);
    let before = accesses();
    let records = snapshot.object_batch(&keys).await.unwrap();
    assert_eq!(accesses() - before, 2);
    for ((index, witnessed), record) in indexes.iter().zip(witnessed).zip(records) {
        let expected = logical_record(*index);
        assert_eq!(record.as_ref(), Some(&expected));
        assert_eq!(
            witnessed,
            Some(WitnessedClosureRecord::new(
                expected,
                ClosureWitness::Absent
            ))
        );
    }
}

#[tokio::test]
async fn witnessed_batches_agree_with_records_and_witnesses() {
    let storage = Arc::new(object_store::memory::InMemory::new());
    let shards = ObjectShardStorage::new(storage, "witnessed".into(), 1 << 20);
    // Every third checkpointed record carries a stored witness.
    let entries = (0..1_100)
        .map(|index| {
            let entry = StoredObject::unvalidated(logical_record(index));
            if index % 3 == 0 {
                entry.witnessed()
            } else {
                entry
            }
        })
        .collect::<Vec<_>>();
    let encoded = encode_object_shard(&entries).unwrap();
    shards.put(&encoded).await.unwrap();
    let mut state = StateData::empty().unwrap();
    state.base_objects = Arc::new(StateShardMap {
        objects: vec![encoded.reference],
        object_count: 1_100,
        validated_count: 367,
        ..StateShardMap::default()
    });
    // A witness recorded after the checkpoint, a record shadowed by the
    // overlay, and records only in the overlay, one of them witnessed.
    state.validated.insert(logical_record(1).key().clone());
    for index in [3, 2_000, 2_001] {
        let record = logical_record(index);
        state.birth_generations.insert(record.key().clone(), 13);
        state.objects.insert(record.key().clone(), record);
    }
    state.validated.insert(logical_record(2_001).key().clone());
    let snapshot = S3WalSnapshot {
        state: Arc::new(state),
        shards: shards.clone(),
    };
    let key = |index| logical_record(index).key().clone();
    let mixed = [2_001, 1, 3, 4_000, 0, 2, 1, 2_000, 4_000, 0].map(key);
    // More than two lookup batches, with duplicates across their bounds.
    let wide = (0..1_100)
        .chain([5_000, 511, 512, 0])
        .chain((1_000..1_100).rev())
        .map(key)
        .collect::<Vec<_>>();
    for keys in [&mixed[..], &wide, &[], &mixed[..1]] {
        let witnessed = snapshot.witnessed_object_batch(keys).await.unwrap();
        let records = snapshot.object_batch(keys).await.unwrap();
        let validated = snapshot.validated_closures(keys).await.unwrap();
        assert_eq!(witnessed.len(), keys.len());
        for (((found, record), validated), key) in
            witnessed.into_iter().zip(records).zip(validated).zip(keys)
        {
            let expected = record.map(|record| {
                assert_eq!(record.key(), key);
                let witness = match validated {
                    true => ClosureWitness::Recorded,
                    false => ClosureWitness::Absent,
                };
                WitnessedClosureRecord::new(record, witness)
            });
            assert_eq!(found, expected, "{key}");
        }
    }
    let witnesses = snapshot
        .witnessed_object_batch(&mixed)
        .await
        .unwrap()
        .into_iter()
        .map(|found| found.map(|found| found.witness()))
        .collect::<Vec<_>>();
    use ClosureWitness::{Absent, Recorded};
    assert_eq!(
        witnesses,
        [
            Some(Recorded),
            Some(Recorded),
            Some(Absent),
            None,
            Some(Recorded),
            Some(Absent),
            Some(Recorded),
            Some(Absent),
            None,
            Some(Recorded),
        ]
    );
}

#[tokio::test]
async fn witnessed_roots_keep_name_order_before_other_witnesses() {
    let directory = tempfile::tempdir().unwrap();
    let snapshot = malformed_checkpoint(&directory).await;
    for order in [[4, 3], [3, 4]] {
        let mut mutation = MetadataMutation::new();
        mutation.mark_validated_closures([2, 3, 4].map(logical_key));
        for (name, index) in ["a", "b"].into_iter().zip(order) {
            mutation.set_root(RootName::try_from(name).unwrap(), logical_key(index));
        }
        let result = apply_mutation(
            &snapshot.shards,
            snapshot.state.as_ref().clone(),
            mutation,
            None,
            None,
        )
        .await;
        if order[0] == 4 {
            assert!(
                matches!(result, Err(MetadataError::MissingObject { missing, from: None }) if missing == logical_key(4))
            );
        } else {
            assert!(matches!(result, Err(MetadataError::Corruption(_))));
        }
    }
}
