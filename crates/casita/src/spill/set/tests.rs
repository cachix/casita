use futures::TryStreamExt;

use super::*;
use crate::coordination::LocalDirectory;
use crate::digest::{BlobId, Digest};
use crate::spill::test_support::{area, files, key};
use crate::spill::{SpillLimits, SpillMetrics};

#[tokio::test]
async fn batched_insertions_match_sequential_sets_across_flush_boundaries() {
    let keys: Vec<_> = (0u32..2051)
        .map(|index| {
            let mut digest = [0; 32];
            digest[..4].copy_from_slice(&index.to_be_bytes());
            ObjectKey::blob(BlobId::new(Digest::from(digest)))
        })
        .collect();
    for limit in [1, 17, 38, 255, 256, 257, 1023, 1024, 1025, 4096] {
        let temp = tempfile::tempdir().unwrap();
        let mut set = SpillSet::new(area(&temp, limit), "batched");
        let mut expected = BTreeSet::new();
        for key in &keys[..37] {
            assert_eq!(
                set.insert(key.clone()).await.unwrap(),
                expected.insert(key.clone())
            );
        }
        assert!(set.insert_batch(&[]).await.unwrap().is_empty());
        let requests: Vec<_> = keys
            .iter()
            .rev()
            .flat_map(|key| [key.clone(), keys[0].clone(), key.clone()])
            .collect();
        for width in [255, 1024, requests.len()] {
            for batch in requests.chunks(width) {
                let flags: Vec<_> = batch
                    .iter()
                    .map(|key| expected.insert(key.clone()))
                    .collect();
                assert_eq!(set.insert_batch(batch).await.unwrap(), flags);
                assert_eq!(set.len(), expected.len());
                assert!(set.memory.len() <= limit);
                assert_eq!(set.spilled(), expected.len() > limit);
            }
        }
        let actual: Vec<_> = set.into_stream().try_collect().await.unwrap();
        assert_eq!(actual, expected.into_iter().collect::<Vec<_>>());
        assert!(files(&temp).is_empty());
    }
}

#[tokio::test]
async fn full_sets_accept_duplicates_and_freeze_without_storage() {
    for limit in [1, 4] {
        let temp = tempfile::tempdir().unwrap();
        let area = SpillArea::new(
            Some(LocalDirectory::resolve(temp.path())),
            SpillLimits {
                max_memory_objects: limit,
                max_spill_bytes: 0,
            },
        );
        let mut set = SpillSet::new(area.clone(), "exact");
        let keys: Vec<_> = (0..limit as u8).map(key).collect();
        assert!(set.insert(keys[0].clone()).await.unwrap());
        let mut batch = keys[1..].to_vec();
        batch.extend_from_slice(&keys);
        let mut flags = vec![true; limit - 1];
        flags.extend(vec![false; limit]);
        assert_eq!(set.insert_batch(&batch).await.unwrap(), flags);
        assert!(!set.insert(keys[0].clone()).await.unwrap());
        assert_eq!(set.insert_batch(&keys).await.unwrap(), vec![false; limit]);
        assert_eq!(set.len(), limit);
        let frozen = set.freeze().await.unwrap();
        assert_eq!(frozen.page(None, limit + 1).await.unwrap(), keys);
        assert_eq!(area.metrics(), SpillMetrics::default());
        assert!(files(&temp).is_empty());
    }
}

#[tokio::test]
async fn only_the_first_distinct_key_beyond_capacity_triggers_spill() {
    for batched in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let mut set = SpillSet::new(area(&temp, 2), "overflow");
        assert!(set.insert(key(1)).await.unwrap());
        assert!(set.insert(key(2)).await.unwrap());
        assert!(!set.spilled());
        if batched {
            assert_eq!(
                set.insert_batch(&[key(1), key(3), key(3), key(2)])
                    .await
                    .unwrap(),
                vec![false, true, false, false]
            );
        } else {
            assert!(set.insert(key(3)).await.unwrap());
        }
        assert!(set.spilled());
        assert_eq!(set.len(), 3);
        let actual: Vec<_> = set.into_stream().try_collect().await.unwrap();
        assert_eq!(actual, vec![key(1), key(2), key(3)]);
        assert!(files(&temp).is_empty());
    }
}

#[tokio::test]
async fn zero_memory_limit_still_spills_the_first_key() {
    for batched in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let mut set = SpillSet::new(area(&temp, 0), "zero");
        if batched {
            assert_eq!(set.insert_batch(&[key(1)]).await.unwrap(), vec![true]);
        } else {
            assert!(set.insert(key(1)).await.unwrap());
        }
        assert!(set.spilled());
        assert!(set.memory.is_empty());
        assert!(set.contains(&key(1)).await.unwrap());
    }
}

#[tokio::test]
async fn batched_insertions_enforce_spill_budget_and_clean_up() {
    let temp = tempfile::tempdir().unwrap();
    let limits = SpillLimits {
        max_memory_objects: 4,
        max_spill_bytes: 1,
    };
    let area = SpillArea::new(Some(LocalDirectory::resolve(temp.path())), limits);
    let mut set = SpillSet::new(area, "batched-budget");
    let keys: Vec<_> = (0..32).map(key).collect();
    let error = set.insert_batch(&keys).await.unwrap_err();
    assert!(matches!(error, Error::LimitExceeded(_)), "{error}");
    drop(set);
    assert!(files(&temp).is_empty());
}

#[tokio::test]
async fn cancelled_batch_can_resume_a_full_write_buffer() {
    let temp = tempfile::tempdir().unwrap();
    let mut set = SpillSet::new(area(&temp, 2), "cancelled-batch");
    set.insert_batch(&[key(1), key(2)]).await.unwrap();
    set.insert(key(3)).await.unwrap();
    // Model the full buffer at the start of a flush, then cancel that
    // flush while it waits for the connection. A later batch must retry
    // the write before it can accept more keys.
    let guard = set.storage.as_ref().unwrap().lock_connection().await;
    set.memory.insert(key(4));
    set.len += 1;
    let mut pending = Box::pin(set.spill());
    assert!(futures::poll!(&mut pending).is_pending());
    drop(pending);
    drop(guard);
    assert_eq!(
        set.insert_batch(&[key(5), key(1), key(5)]).await.unwrap(),
        vec![true, false, false]
    );
    assert_eq!(set.len(), 5);
    assert!(set.memory.len() < 2);
    drop(set);
    assert!(files(&temp).is_empty());
}

#[tokio::test]
async fn a_small_set_never_touches_storage() {
    let temp = tempfile::tempdir().unwrap();
    let mut set = SpillSet::new(area(&temp, 1024), "visited");

    assert!(set.insert(key(2)).await.unwrap());
    assert!(set.insert(key(1)).await.unwrap());
    assert!(!set.insert(key(1)).await.unwrap());
    assert_eq!(set.len(), 2);
    assert!(set.contains(&key(1)).await.unwrap());
    assert!(!set.contains(&key(3)).await.unwrap());
    assert!(!set.spilled());
    assert!(files(&temp).is_empty());

    let mut seen = Vec::new();
    set.for_each(|key| {
        seen.push(key);
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(seen, vec![key(1), key(2)]);
}

#[tokio::test]
async fn a_set_larger_than_memory_spills_and_still_answers_exactly() {
    let temp = tempfile::tempdir().unwrap();
    let mut set = SpillSet::new(area(&temp, 4), "visited");

    // Inserted out of order, and with repeats, to prove dedup survives the
    // move to storage.
    for byte in [9u8, 3, 7, 1, 5, 3, 9, 2, 8, 4, 6, 0] {
        set.insert(key(byte)).await.unwrap();
    }
    assert!(set.spilled());
    assert_eq!(set.len(), 10);
    assert!(!files(&temp).is_empty());

    for byte in 0..10u8 {
        assert!(set.contains(&key(byte)).await.unwrap(), "missing {byte}");
    }
    assert!(!set.contains(&key(200)).await.unwrap());
    assert!(!set.insert(key(7)).await.unwrap());

    // Enumeration is canonical order, exactly as an in-memory set would be.
    let mut seen = Vec::new();
    set.for_each(|key| {
        seen.push(key);
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(seen, (0..10u8).map(key).collect::<Vec<_>>());
}

#[tokio::test]
async fn cached_set_statements_rebind_across_flushes_and_pages() {
    let temp = tempfile::tempdir().unwrap();
    let mut set = SpillSet::new(area(&temp, 17), "visited");
    let expected: Vec<_> = (0u32..2051)
        .map(|index| {
            let mut bytes = [0u8; 32];
            bytes[..4].copy_from_slice(&index.to_be_bytes());
            ObjectKey::blob(BlobId::new(Digest::from(bytes)))
        })
        .collect();
    let absent = key(255);
    for item in expected.iter().rev() {
        assert!(set.insert(item.clone()).await.unwrap());
        // Hits leave the one-row result unexhausted. Following them with
        // misses and writes exercises reset and rebinding of cached SQL.
        assert!(set.contains(item).await.unwrap());
        assert!(!set.contains(&absent).await.unwrap());
        assert!(!set.insert(item.clone()).await.unwrap());
    }
    assert_eq!(set.len(), expected.len());
    let frozen = set.freeze().await.unwrap();
    for limit in [1, 127, 1024, 4096] {
        let mut observed = Vec::new();
        let mut after = None;
        loop {
            let page = frozen.page(after, limit).await.unwrap();
            assert!(page.len() <= limit);
            if page.is_empty() {
                break;
            }
            after = page.last().cloned();
            observed.extend(page);
        }
        assert_eq!(observed, expected);
    }
    drop(frozen);
    assert!(files(&temp).is_empty());
}

#[tokio::test]
async fn streamed_difference_matches_sets_across_pages_and_storage_modes() {
    let numbered = |index: u32| {
        let mut bytes = [0u8; 32];
        bytes[..4].copy_from_slice(&index.to_be_bytes());
        ObjectKey::blob(BlobId::new(Digest::from(bytes)))
    };
    let left: BTreeSet<_> = (0..3077).filter(|i| i % 3 != 0).map(numbered).collect();
    let right: BTreeSet<_> = (0..4111).filter(|i| i % 5 != 0).map(numbered).collect();
    for (left_limit, right_limit) in [(17, 17), (4096, 4096), (17, 4096), (4096, 17)] {
        let temp = tempfile::tempdir().unwrap();
        let mut a = SpillSet::new(area(&temp, left_limit), "left");
        let mut b = SpillSet::new(area(&temp, right_limit), "right");
        for key in left.iter().rev() {
            a.insert(key.clone()).await.unwrap();
        }
        for key in &right {
            b.insert(key.clone()).await.unwrap();
        }
        let observed: Vec<_> = a.into_difference(b).try_collect().await.unwrap();
        assert_eq!(
            observed,
            left.difference(&right).cloned().collect::<Vec<_>>()
        );
        assert!(files(&temp).is_empty());
    }
}

#[tokio::test]
async fn streamed_difference_handles_empty_equal_and_disjoint_sets() {
    for (left, right) in [
        (vec![], vec![1, 2, 3]),
        (vec![1, 2, 3], vec![]),
        (vec![1, 2, 3], vec![1, 2, 3]),
        (vec![3, 4, 5], vec![1, 2]),
        (vec![1, 2], vec![3, 4, 5]),
        (vec![1, 2, 3, 4, 5], vec![1, 3]),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let mut a = SpillSet::new(area(&temp, 2), "left");
        let mut b = SpillSet::new(area(&temp, 2), "right");
        for item in &left {
            a.insert(key(*item)).await.unwrap();
        }
        for item in &right {
            b.insert(key(*item)).await.unwrap();
        }
        let expected: Vec<_> = left
            .into_iter()
            .filter(|item| !right.contains(item))
            .map(key)
            .collect();
        let observed: Vec<_> = a.into_difference(b).try_collect().await.unwrap();
        assert_eq!(observed, expected);
        assert!(files(&temp).is_empty());
    }
}

#[tokio::test]
async fn dropping_a_difference_stream_releases_both_spill_sets() {
    let temp = tempfile::tempdir().unwrap();
    let mut left = SpillSet::new(area(&temp, 2), "left");
    let mut right = SpillSet::new(area(&temp, 2), "right");
    for item in 0..10 {
        left.insert(key(item)).await.unwrap();
        if item % 2 == 0 {
            right.insert(key(item)).await.unwrap();
        }
    }
    {
        let mut difference = std::pin::pin!(left.into_difference(right));
        assert_eq!(difference.next().await.unwrap().unwrap(), key(1));
        assert!(!files(&temp).is_empty());
    }
    assert!(files(&temp).is_empty());
}

#[tokio::test]
async fn batched_membership_preserves_order_across_storage_and_buffer() {
    let expected: Vec<_> = (0u32..2051)
        .map(|index| {
            let mut bytes = [0u8; 32];
            bytes[..4].copy_from_slice(&index.to_be_bytes());
            ObjectKey::blob(BlobId::new(Digest::from(bytes)))
        })
        .collect();
    let queries: Vec<_> = expected
        .iter()
        .rev()
        .flat_map(|item| [item.clone(), key(255), item.clone()])
        .collect();
    let answers: Vec<_> = queries
        .iter()
        .map(|item| expected.binary_search(item).is_ok())
        .collect();
    for limit in [17, 1024, 4096] {
        let temp = tempfile::tempdir().unwrap();
        let mut set = SpillSet::new(area(&temp, limit), "visited");
        assert!(
            set.contains_batch(&[] as &[ObjectKey])
                .await
                .unwrap()
                .is_empty()
        );
        for item in &expected {
            set.insert(item.clone()).await.unwrap();
        }
        assert_eq!(set.spilled(), expected.len() > limit);
        // Spilled cases have both persisted keys and unflushed entries.
        assert!(!set.memory.is_empty());
        for _ in 0..2 {
            assert_eq!(set.contains_batch(&queries).await.unwrap(), answers);
        }
        assert!(
            set.contains_batch(&[] as &[ObjectKey])
                .await
                .unwrap()
                .is_empty()
        );
        let set = set.freeze().await.unwrap();
        assert_eq!(set.contains_batch(&queries).await.unwrap(), answers);
        assert!(
            set.contains_batch(&[] as &[ObjectKey])
                .await
                .unwrap()
                .is_empty()
        );
        drop(set);
        assert!(files(&temp).is_empty());
    }
}

#[tokio::test]
async fn cached_set_reads_roll_back_an_abandoned_write() {
    let temp = tempfile::tempdir().unwrap();
    let mut set = SpillSet::new(area(&temp, 2), "visited");
    set.insert(key(1)).await.unwrap();
    set.insert(key(2)).await.unwrap();
    set.spill().await.unwrap();
    assert!(set.contains(&key(1)).await.unwrap());
    assert!(!set.contains(&key(3)).await.unwrap());
    let storage = set.storage.as_ref().unwrap();
    let failure = storage
        .with_connection(SpillOp::Write, |connection| {
            Box::pin(async move {
                let transaction = connection.transaction().await?;
                let mut insert = transaction
                    .prepare_cached("INSERT INTO entries (key) VALUES (?1)")
                    .await?;
                insert.execute(params![key(3).encode_spill()]).await?;
                // The second insertion fails after a successful write;
                // dropping the transaction defers rollback in Turso.
                insert.execute(params![key(3).encode_spill()]).await?;
                Ok(())
            })
        })
        .await;
    assert!(failure.is_err());
    assert_eq!(
        set.insert_batch(&[key(4), key(1), key(4)]).await.unwrap(),
        vec![true, false, false]
    );
    assert_eq!(
        set.contains_batch(&[key(3), key(1), key(3)]).await.unwrap(),
        vec![false, true, false]
    );
    assert!(!set.contains(&key(3)).await.unwrap());
    assert!(set.contains(&key(1)).await.unwrap());
    assert!(!set.insert(key(4)).await.unwrap());
    assert!(set.insert(key(5)).await.unwrap());
    let frozen = set.freeze().await.unwrap();
    assert_eq!(
        frozen.page(None, 10).await.unwrap(),
        vec![key(1), key(2), key(4), key(5)]
    );
    drop(frozen);
    assert!(files(&temp).is_empty());
}

#[tokio::test]
async fn a_set_that_outgrows_its_spill_budget_fails() {
    let temp = tempfile::tempdir().unwrap();
    let area = SpillArea::new(
        Some(LocalDirectory::resolve(temp.path())),
        SpillLimits {
            max_memory_objects: 4,
            max_spill_bytes: 1,
        },
    );
    let mut set = SpillSet::new(area, "visited");

    let mut result = Ok(true);
    for byte in 0..32u8 {
        result = set.insert(key(byte)).await;
        if result.is_err() {
            break;
        }
    }
    let error = result.expect_err("a one byte budget cannot hold a spilled set");
    assert!(error.to_string().contains("limit is 1"), "{error}");
}

#[tokio::test]
async fn repeated_misses_remain_unique_across_a_mid_batch_flush() {
    for limit in [1, 2, 3, 5, 8, 16] {
        for membership in [MembershipCheck::OnInsert, MembershipCheck::BeforeLookup] {
            let temp = tempfile::tempdir().unwrap();
            let mut set = SpillSet::new(area(&temp, limit), "misses");
            let mut expected = BTreeSet::new();
            for batch in [[0, 1, 2, 3, 4, 5], [1, 6, 6, 7, 8, 6], [8, 9, 7, 6, 9, 9]] {
                let keys = batch.map(key).to_vec();
                let mut pending = set
                    .pending_insertions(keys.clone(), membership)
                    .await
                    .unwrap();
                let mut accepted = Vec::new();
                let lookups = pending.keys().to_vec();
                for k in lookups {
                    let value = (k != key(7)).then_some(k);
                    if let Some(item) = pending.insert_next(value).await.unwrap() {
                        accepted.push(item);
                    }
                }
                let mut first = Vec::new();
                for k in keys {
                    if k != key(7) && expected.insert(k.clone()) {
                        first.push((k, expected.len()));
                    }
                }
                assert_eq!(accepted, first);
                assert_eq!(set.len(), expected.len());
            }
            let actual: Vec<_> = set.into_stream().try_collect().await.unwrap();
            assert_eq!(actual, expected.into_iter().collect::<Vec<_>>());
        }
    }
}

#[tokio::test]
async fn cancelled_pending_insertions_retry_the_flush_without_marking_unread_keys() {
    let temp = tempfile::tempdir().unwrap();
    let mut set = SpillSet::new(area(&temp, 2), "pending");
    set.insert_batch(&[key(1), key(2), key(3)]).await.unwrap();
    {
        let mut batch = set
            .pending_insertions(vec![key(4), key(5)], MembershipCheck::BeforeLookup)
            .await
            .unwrap();
        let _guard = batch.set.storage.as_ref().unwrap().lock_connection().await;
        let mut insert = Box::pin(batch.insert_next(Some(())));
        assert!(futures::poll!(&mut insert).is_pending());
    }
    assert_eq!(set.memory.len(), 2);
    let mut retry = set
        .pending_insertions(vec![key(4), key(5)], MembershipCheck::BeforeLookup)
        .await
        .unwrap();
    assert_eq!(retry.keys(), &[key(5)]);
    assert_eq!(retry.insert_next(Some(())).await.unwrap(), Some(((), 5)));
    assert_eq!(set.memory.len(), 1);
    let actual: Vec<_> = set.into_stream().try_collect().await.unwrap();
    assert_eq!(actual, (1..=5).map(key).collect::<Vec<_>>());
    assert!(files(&temp).is_empty());
}

#[tokio::test]
async fn pending_lookups_spill_only_for_a_new_present_record_beyond_capacity() {
    for membership in [MembershipCheck::BeforeLookup, MembershipCheck::OnInsert] {
        let temp = tempfile::tempdir().unwrap();
        let mut set = SpillSet::new(area(&temp, 2), "pending");
        set.insert_batch(&[key(1), key(2)]).await.unwrap();
        {
            let mut batch = set
                .pending_insertions(vec![key(2), key(3)], membership)
                .await
                .unwrap();
            if membership == MembershipCheck::OnInsert {
                assert_eq!(batch.insert_next(Some(())).await.unwrap(), None);
            }
            assert_eq!(batch.keys(), &[key(3)]);
            assert_eq!(batch.insert_next(None::<()>).await.unwrap(), None);
        }
        assert!(!set.spilled());
        let mut batch = set
            .pending_insertions(vec![key(3)], membership)
            .await
            .unwrap();
        assert_eq!(batch.insert_next(Some(())).await.unwrap(), Some(((), 3)));
        assert!(set.spilled());
    }
}
