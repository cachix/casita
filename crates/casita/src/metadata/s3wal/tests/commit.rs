use super::*;

// Reconcile a delayed acknowledgement after another handle has read
// and extended the first writer's commit. No timing assumptions.
#[tokio::test]
async fn reconcile_published_record_behind_a_successor() {
    check_delayed_ack(0).await;
    check_delayed_ack(MAX_TAIL_DELTAS).await;
}

async fn check_delayed_ack(before: usize) {
    use s3wal::AppendContention::{Durable, Indeterminate, Retryable};

    let storage = Arc::new(object_store::memory::InMemory::new());
    let a = S3WalMetadataStore::open(storage.clone(), "casita/state", "first")
        .await
        .unwrap();
    let mut original = a.opened_snapshot().revision();
    for _ in 0..before {
        original = a
            .commit(&original, MetadataMutation::new())
            .await
            .unwrap()
            .revision;
    }
    let position = a
        .load_state_at_manifest()
        .await
        .unwrap()
        .next_write_position;
    let first = a
        .commit(&original, MetadataMutation::new())
        .await
        .unwrap()
        .revision;
    let view = a.load_state_at_manifest().await.unwrap();
    let record = a
        .read_record_at(
            &a.reader().await.unwrap(),
            &view.manifest_and_witness.manifest,
            position,
        )
        .await
        .unwrap();

    let b = S3WalMetadataStore::open(storage, "casita/state", "second")
        .await
        .unwrap();
    assert_eq!(b.opened_snapshot().revision(), first);
    let second = b
        .commit(&first, MetadataMutation::new())
        .await
        .unwrap()
        .revision;
    for kind in [Durable, Indeterminate] {
        let result = reconcile_contention(&a, original, first, None, kind, position, &record).await;
        assert!(matches!(result, Ok(None)), "lost acknowledgement: {kind:?}");
        assert_eq!(a.opened_snapshot().revision(), second);
    }

    // A different record at the same slot must never authorize success.
    let other = fresh_revision(Some(original)).unwrap();
    for kind in [Retryable, Indeterminate] {
        assert!(matches!(
            reconcile_contention(&a, original, other, None, kind, position, b"other").await,
            Err(MetadataError::StaleRevision { actual, .. }) if actual == second
        ));
    }
    assert!(matches!(
        reconcile_contention(&a, original, other, None, Durable, position, b"other").await,
        Err(MetadataError::Backend(_))
    ));

    // Removing the evidence must not turn an ambiguous write into a
    // retryable stale revision.
    b.collect_wal(Duration::ZERO).await.unwrap();
    let after = b.load_state_at_manifest().await.unwrap();
    assert!(after.manifest_and_witness.manifest.oldest_timestamp() > position);
    for kind in [Indeterminate, Durable] {
        assert!(matches!(
            reconcile_contention(&a, original, first, None, kind, position, &record).await,
            Err(MetadataError::Backend(_))
        ));
    }
}

#[tokio::test]
async fn cloned_handle_serializes_same_revision_commits() {
    let storage = Arc::new(object_store::memory::InMemory::new());
    let store = S3WalMetadataStore::open(storage, "casita/state", "writer")
        .await
        .unwrap();
    let clone = store.clone();
    let expected = store.snapshot().await.unwrap().revision();

    let (left, right) = tokio::join!(
        store.commit(&expected, MetadataMutation::new()),
        clone.commit(&expected, MetadataMutation::new())
    );
    let outcomes = [left, right];
    assert_eq!(outcomes.iter().filter(|outcome| outcome.is_ok()).count(), 1);
    assert!(
        outcomes
            .iter()
            .any(|outcome| matches!(outcome, Err(MetadataError::StaleRevision { .. })))
    );
}

#[tokio::test]
async fn high_fanout_cloned_commits_have_one_durable_winner() {
    let storage = Arc::new(object_store::memory::InMemory::new());
    let store = S3WalMetadataStore::open(storage, "casita/state", "writer")
        .await
        .unwrap();
    let expected = store.snapshot().await.unwrap().revision();
    let outcomes = futures::future::join_all((0..8).map(|_| {
        let store = store.clone();
        boxed_wal_future(async move { store.commit(&expected, MetadataMutation::new()).await })
    }))
    .await;
    let winners = outcomes
        .iter()
        .filter_map(|outcome| outcome.as_ref().ok())
        .collect::<Vec<_>>();

    assert_eq!(winners.len(), 1, "unexpected commit outcomes: {outcomes:?}");
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, Err(MetadataError::StaleRevision { .. })))
            .count(),
        7,
        "unexpected commit outcomes: {outcomes:?}"
    );
    assert_eq!(
        store.snapshot().await.unwrap().revision(),
        winners[0].revision
    );
}

#[tokio::test]
async fn commit_conditions_on_the_manifest_that_supplied_its_state() {
    let _lock = rustfs_test_lock().lock().await;
    let rustfs = Rustfs::start();
    let storage = rustfs_storage(&rustfs).await;
    let delayed = S3WalMetadataStore::open(storage.clone(), "casita/state", "delayed")
        .await
        .unwrap();
    let winner = S3WalMetadataStore::open(storage, "casita/state", "winner")
        .await
        .unwrap();
    let expected = delayed.snapshot().await.unwrap().revision();
    let loaded = delayed.load_state_at_manifest().await.unwrap();
    let committed = winner
        .commit(&expected, MetadataMutation::new())
        .await
        .unwrap();

    let outcome = delayed
        .commit_loaded(expected, MetadataMutation::new(), None, loaded)
        .await;
    assert!(
        matches!(
            outcome,
            Err(MetadataError::StaleRevision { actual, .. }) if actual == committed.revision
        ),
        "unexpected delayed commit outcome: {outcome:?}"
    );
}
