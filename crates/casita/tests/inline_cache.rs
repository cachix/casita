#![cfg(feature = "native")]

use casita::{MetadataChange, MetadataCheck, MetadataCommitResult, MetadataKey, Repository};

fn key(name: &[u8]) -> MetadataKey {
    MetadataKey::new("example.eval.v1".parse().unwrap(), name.to_vec())
}

fn set(key: &MetadataKey, bytes: &'static [u8]) -> MetadataChange {
    MetadataChange::Set {
        key: key.clone(),
        value: bytes.into(),
    }
}

#[tokio::test]
async fn cache_writes_are_atomic_and_ordinary_overwrites_are_permanent() {
    let dir = tempfile::tempdir().unwrap();
    for repo in [
        Repository::memory().unwrap(),
        Repository::local(dir.path()).await.unwrap(),
    ] {
        let keys = [key(b""), key(b"\0\xff"), key(b"retained"), key(b"new")];
        let [a, b, c, d] = &keys;
        repo.commit_cache(
            vec![],
            vec![set(a, b"one"), set(b, b"two"), set(c, b"same")],
        )
        .await
        .unwrap();
        let held = repo.metadata_reader().await.unwrap();
        let before = held.get(&keys).await.unwrap();
        assert_eq!(
            before,
            [
                Some("one".into()),
                Some("two".into()),
                Some("same".into()),
                None
            ]
        );
        let result = repo
            .commit_cache(
                vec![MetadataCheck::Record {
                    key: a.clone(),
                    expected: None,
                }],
                vec![
                    set(b, b"wrong"),
                    set(d, b"wrong"),
                    MetadataChange::Delete { key: c.clone() },
                ],
            )
            .await
            .unwrap();
        assert_eq!(result, MetadataCommitResult::Conflict { check_index: 0 });
        assert_eq!(repo.get(&keys).await.unwrap(), before);
        repo.commit(vec![], vec![set(c, b"same")]).await.unwrap();
        repo.commit_cache(vec![], vec![set(a, b"one"), set(d, b"four")])
            .await
            .unwrap();
        assert_eq!(repo.trim_cache(0).await.unwrap(), 0);
        assert!(repo.trim_cache(257).await.is_err());
        assert_eq!(repo.trim_cache(1).await.unwrap(), 1);
        assert_eq!(
            repo.get(&keys).await.unwrap(),
            [
                Some("one".into()),
                None,
                Some("same".into()),
                Some("four".into())
            ]
        );
        assert_eq!(repo.trim_cache(256).await.unwrap(), 2);
        assert_eq!(repo.trim_cache(256).await.unwrap(), 0);
        assert_eq!(
            repo.get(&keys).await.unwrap(),
            [None, None, Some("same".into()), None]
        );
        assert_eq!(held.get(&keys).await.unwrap(), before);
        assert!(repo.roots().await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn eviction_survives_reopen_and_ordinary_collection_preserves_cache_entries() {
    let dir = tempfile::tempdir().unwrap();
    let keys = [key(b"deleted"), key(b"cached"), key(b"permanent")];
    let [a, b, c] = &keys;
    let repo = Repository::local(dir.path()).await.unwrap();
    repo.commit_cache(vec![], vec![set(a, b"a"), set(b, b"b")])
        .await
        .unwrap();
    repo.commit(
        vec![],
        vec![MetadataChange::Delete { key: a.clone() }, set(c, b"c")],
    )
    .await
    .unwrap();
    repo.vacuum().await.unwrap();
    repo.flush().await.unwrap();
    drop(repo);
    let reopened = Repository::local(dir.path()).await.unwrap();
    assert_eq!(
        reopened.get(&keys).await.unwrap(),
        [None, Some("b".into()), Some("c".into())]
    );
    assert_eq!(reopened.trim_cache(1).await.unwrap(), 1);
    assert_eq!(
        reopened.get(&keys).await.unwrap(),
        [None, None, Some("c".into())]
    );
}

#[tokio::test]
async fn bounded_trim_searches_beyond_the_first_policy_page() {
    let repo = Repository::memory().unwrap();
    let oldest = key(b"zzzz");
    repo.commit_cache(vec![], vec![set(&oldest, b"old")])
        .await
        .unwrap();
    let changes = (0..1100)
        .map(|i: u32| set(&key(&i.to_be_bytes()), b"new"))
        .collect();
    repo.commit_cache(vec![], changes).await.unwrap();
    assert_eq!(repo.trim_cache(1).await.unwrap(), 1);
    assert_eq!(repo.get(&[oldest]).await.unwrap(), [None]);
    assert_eq!(repo.trim_cache(256).await.unwrap(), 256);
}

#[tokio::test]
async fn trim_splits_reads_at_the_metadata_byte_limit() {
    let repo = Repository::memory().unwrap();
    let bytes = bytes::Bytes::from(vec![42; 1024 * 1024]);
    for batch in 0..2 {
        let changes = (0..9)
            .map(|index| MetadataChange::Set {
                key: key(&[batch, index]),
                value: bytes.clone(),
            })
            .collect();
        repo.commit_cache(vec![], changes).await.unwrap();
    }
    assert_eq!(repo.trim_cache(256).await.unwrap(), 18);
}

#[tokio::test]
async fn invalid_cache_batches_cannot_partially_write_or_forge_policies() {
    let repo = Repository::memory().unwrap();
    let good = key(b"good");
    for invalid in [
        key(&vec![0; 4096]),
        MetadataKey::new("casita.root-retention.v1".parse().unwrap(), "a"),
        MetadataKey::new("casita.record-retention.v1".parse().unwrap(), "a"),
        good.clone(),
    ] {
        assert!(
            repo.commit_cache(vec![], vec![set(&good, b"ok"), set(&invalid, b"bad")])
                .await
                .is_err()
        );
    }
    let marker = MetadataKey::new(
        "casita.record-retention.v1".parse().unwrap(),
        "example.eval.v1\0good",
    );
    assert!(
        repo.commit(vec![], vec![set(&marker, b"bad")])
            .await
            .is_err()
    );
    assert_eq!(repo.get(&[good]).await.unwrap(), [None]);
}

#[cfg(feature = "experimental")]
#[tokio::test]
async fn inline_replacement_removes_a_blob_root_in_the_same_commit() {
    use casita::experimental::{MetadataStore, Repository as Core};
    let repo = Core::memory().unwrap();
    let name: casita::RootName = "example/eval/large".parse().unwrap();
    let session = repo.mutation_session().await.unwrap();
    let blob = session.stage_blob(b"old payload").await.unwrap();
    let target = blob.record().key().clone();
    session
        .publish_rooted(vec![blob], name.clone(), target.clone())
        .await
        .unwrap();
    drop(session);
    let slot = key(b"slot");
    let replace = || {
        vec![
            set(&slot, b"inline"),
            MetadataChange::RemoveRoot { name: name.clone() },
        ]
    };
    let check = |expected| {
        vec![MetadataCheck::Root {
            name: name.clone(),
            expected,
        }]
    };
    assert!(
        repo.commit_cache(
            vec![],
            vec![MetadataChange::SetRoot {
                name: name.clone(),
                target: target.clone()
            }]
        )
        .await
        .is_err()
    );
    assert!(matches!(
        repo.commit_cache(check(None), replace()).await.unwrap(),
        MetadataCommitResult::Conflict { .. }
    ));
    let before = repo.metadata().snapshot().await.unwrap();
    assert_eq!(before.root(&name).await.unwrap(), Some(target.clone()));
    assert_eq!(
        before.get(std::slice::from_ref(&slot)).await.unwrap(),
        [None]
    );
    repo.commit_cache(check(Some(target)), replace())
        .await
        .unwrap();
    let after = repo.metadata().snapshot().await.unwrap();
    assert_eq!(
        after.generation().unwrap(),
        before.generation().unwrap() + 1
    );
    assert_eq!(after.root(&name).await.unwrap(), None);
    assert_eq!(
        after.get(std::slice::from_ref(&slot)).await.unwrap(),
        [Some("inline".into())]
    );
    drop(after);
    drop(before);

    // Publishing a blob again must clear the old inline eviction policy.
    let session = repo.mutation_session().await.unwrap();
    let blob = session.stage_blob(b"new payload").await.unwrap();
    let target = blob.record().key().clone();
    session
        .publish_with_metadata(
            vec![blob],
            vec![],
            vec![
                set(&slot, b"blob pointer"),
                MetadataChange::SetRoot {
                    name: name.clone(),
                    target: target.clone(),
                },
            ],
        )
        .await
        .unwrap();
    drop(session);
    assert_eq!(repo.trim_cache(256).await.unwrap(), 0);
    let restored = repo.metadata().snapshot().await.unwrap();
    assert_eq!(restored.root(&name).await.unwrap(), Some(target));
    assert_eq!(
        restored.get(&[slot]).await.unwrap(),
        [Some("blob pointer".into())]
    );
}

#[tokio::test]
async fn local_batches_preserve_binary_keys_order_checks_and_eviction_age() {
    let dir = tempfile::tempdir().unwrap();
    let repo = Repository::local(dir.path()).await.unwrap();
    let mut keys = (0..65u8).map(|i| key(&[0, 255, i])).collect::<Vec<_>>();
    keys[0] = key(b"");
    keys[64] = MetadataKey::new("other.eval.v1".parse().unwrap(), b"".as_slice());
    let write = || {
        keys.iter()
            .enumerate()
            .rev()
            .map(|(i, k)| MetadataChange::Set {
                key: k.clone(),
                value: vec![i as u8; i].into(),
            })
            .collect()
    };
    let initial = repo.metadata_reader().await.unwrap();
    repo.commit_cache(vec![], write()).await.unwrap();
    let held = repo.metadata_reader().await.unwrap();
    let before = held.get(&keys).await.unwrap();
    assert_eq!(initial.get(&keys[..64]).await.unwrap(), vec![None; 64]);
    drop(initial);
    for width in [15, 16, 17, 31, 32, 33, 63, 64, 65, 4096] {
        let request: Vec<_> = (0..width)
            .map(|i| {
                if i % 3 == 0 {
                    key(b"missing")
                } else {
                    keys[i % 64].clone()
                }
            })
            .collect();
        let wanted: Vec<_> = (0..width)
            .map(|i| {
                if i % 3 == 0 {
                    None
                } else {
                    Some(vec![(i % 64) as u8; i % 64].into())
                }
            })
            .collect();
        assert_eq!(repo.get(&request).await.unwrap(), wanted);
        assert_eq!(held.get(&request).await.unwrap(), wanted);
    }
    let checks = vec![
        MetadataCheck::Record {
            key: keys[1].clone(),
            expected: before[1].clone(),
        },
        MetadataCheck::Record {
            key: keys[2].clone(),
            expected: None,
        },
    ];
    assert_eq!(
        repo.commit_cache(checks, write()).await.unwrap(),
        MetadataCommitResult::Conflict { check_index: 1 }
    );
    assert_eq!(
        repo.metadata_reader().await.unwrap().revision(),
        held.revision()
    );
    let sentinel = key(b"sentinel");
    repo.commit_cache(vec![], vec![set(&sentinel, b"old")])
        .await
        .unwrap();
    // Equal value bytes must still refresh the eviction generations.
    repo.commit_cache(vec![], write()).await.unwrap();
    assert_eq!(repo.trim_cache(1).await.unwrap(), 1);
    assert_eq!(repo.get(&[sentinel]).await.unwrap(), [None]);
    assert_eq!(repo.get(&keys).await.unwrap(), before);
    repo.commit(vec![], vec![set(&keys[0], b"")]).await.unwrap();
    assert_eq!(repo.trim_cache(256).await.unwrap(), 64);
    assert_eq!(repo.get(&keys).await.unwrap()[0], Some("".into()));
    assert_eq!(held.get(&keys).await.unwrap(), before);
}

#[tokio::test]
async fn local_batch_read_budget_counts_duplicates_including_across_chunks() {
    let dir = tempfile::tempdir().unwrap();
    let repo = Repository::local(dir.path()).await.unwrap();
    let large = key(b"large");
    repo.commit_cache(
        vec![],
        vec![MetadataChange::Set {
            key: large.clone(),
            value: vec![17; 1024 * 1024].into(),
        }],
    )
    .await
    .unwrap();
    let mut request = vec![key(b"missing"); 32];
    request.extend(vec![large.clone(); 16]);
    assert_eq!(repo.get(&request).await.unwrap().len(), 48);
    request.push(large);
    assert!(repo.get(&request).await.is_err());
    assert!(
        repo.metadata_reader()
            .await
            .unwrap()
            .get(&request)
            .await
            .is_err()
    );
}

#[cfg(feature = "experimental")]
#[tokio::test]
async fn local_batched_replacement_removes_only_requested_roots_and_policies() {
    use casita::RootRetention;
    use casita::experimental::{MetadataStore, Repository as Core};
    let dir = tempfile::tempdir().unwrap();
    let repo = Core::local(dir.path()).await.unwrap();
    let session = repo.mutation_session().await.unwrap();
    let blob = session.stage_blob(b"still reachable").await.unwrap();
    let target = blob.record().key().clone();
    let name = |i: usize| format!("bench/{i}").parse::<casita::RootName>().unwrap();
    session
        .publish_with_metadata(
            vec![blob],
            vec![],
            (0..66)
                .map(|i| MetadataChange::SetRoot {
                    name: name(i),
                    target: target.clone(),
                })
                .collect(),
        )
        .await
        .unwrap();
    drop(session);
    for i in [0, 32, 64, 65] {
        repo.set_root_retention(&name(i), RootRetention::Evictable)
            .await
            .unwrap();
    }
    let write = || {
        (0..65)
            .flat_map(|i| {
                [
                    set(&key(&[i as u8]), b"new"),
                    MetadataChange::RemoveRoot { name: name(i) },
                ]
            })
            .collect()
    };
    let before = repo.metadata().snapshot().await.unwrap();
    assert_eq!(
        repo.commit_cache(
            vec![MetadataCheck::Root {
                name: name(64),
                expected: None
            }],
            write()
        )
        .await
        .unwrap(),
        MetadataCommitResult::Conflict { check_index: 0 }
    );
    assert_eq!(
        before.revision(),
        repo.metadata().snapshot().await.unwrap().revision()
    );
    repo.commit_cache(
        vec![MetadataCheck::Root {
            name: name(64),
            expected: Some(target.clone()),
        }],
        write(),
    )
    .await
    .unwrap();
    let after = repo.metadata().snapshot().await.unwrap();
    assert_eq!(
        after.generation().unwrap(),
        before.generation().unwrap() + 1
    );
    for i in 0..65 {
        assert_eq!(before.root(&name(i)).await.unwrap().as_ref(), Some(&target));
        assert_eq!(after.root(&name(i)).await.unwrap(), None);
        assert_eq!(
            after
                .get(&[MetadataKey::new(
                    "casita.root-retention.v1".parse().unwrap(),
                    format!("bench/{i}")
                )])
                .await
                .unwrap(),
            [None]
        );
    }
    assert_eq!(
        repo.root_retention(&name(65)).await.unwrap(),
        Some(RootRetention::Evictable)
    );
    drop((before, after));
    repo.vacuum().await.unwrap();
    repo.flush().await.unwrap();
    drop(repo);
    let reopened = Repository::local(dir.path()).await.unwrap();
    assert_eq!(reopened.root(&name(65)).await.unwrap(), Some(target));
    assert_eq!(reopened.trim_cache(256).await.unwrap(), 65);
}

#[cfg(feature = "experimental")]
#[tokio::test]
async fn local_batch_clears_a_stale_policy_even_with_no_named_roots() {
    use casita::experimental::{MetadataMutation, MetadataStore, Repository as Core};
    let dir = tempfile::tempdir().unwrap();
    let repo = Core::local(dir.path()).await.unwrap();
    let stale = MetadataKey::new("casita.root-retention.v1".parse().unwrap(), "stale");
    let other = MetadataKey::new("casita.root-retention.v1".parse().unwrap(), "other");
    repo.metadata()
        .commit_checked(
            MetadataMutation::with_metadata(
                vec![],
                vec![set(&stale, b"legacy"), set(&other, b"other")],
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let mut changes = (0..32).map(|i| set(&key(&[i]), b"new")).collect::<Vec<_>>();
    changes.push(MetadataChange::RemoveRoot {
        name: "stale".parse().unwrap(),
    });
    repo.commit_cache(vec![], changes).await.unwrap();
    let snapshot = repo.metadata().snapshot().await.unwrap();
    assert_eq!(
        snapshot.get(&[stale, other]).await.unwrap(),
        [None, Some("other".into())]
    );
}
