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
