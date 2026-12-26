#![cfg(all(feature = "native", feature = "experimental"))]

use casita::experimental::{
    ConditionalPublishResult, MetadataStore, Repository, RepositoryError, RootBatch,
    flush_repository_leases,
};
use casita::import::UnrootedFilesystemImport;
use casita::{RootName, RootRetention};

#[tokio::test]
async fn conditional_batch_publishes_all_targets_and_policies_or_neither() {
    use RootRetention::{Evictable, Permanent};
    let directory = tempfile::tempdir().unwrap();
    for repo in [
        Repository::memory().unwrap().into_erased(),
        Repository::local(directory.path())
            .await
            .unwrap()
            .into_erased(),
    ] {
        let session = repo.mutation_session().await.unwrap();
        let build: RootName = "build/result".parse().unwrap();
        let release: RootName = "release/current".parse().unwrap();
        let a = session.stage_blob(b"first").await.unwrap();
        let b = session.stage_blob(b"second").await.unwrap();
        let first = a.record().key().clone();
        let second = b.record().key().clone();
        let mut batch = RootBatch::new();
        batch
            .expect(build.clone(), None)
            .set_with_retention(build.clone(), first.clone(), Evictable)
            .set_with_retention(release.clone(), second.clone(), Permanent);
        let result = session.publish_root_batch(vec![a, b], batch).await.unwrap();
        let ConditionalPublishResult::Committed(commit) = result else {
            panic!("unexpected conflict")
        };
        assert_eq!((commit.objects_inserted, commit.roots_changed), (2, 2));
        assert_eq!(repo.root_retention(&build).await.unwrap(), Some(Evictable));
        assert_eq!(
            repo.root_retention(&release).await.unwrap(),
            Some(Permanent)
        );

        let candidate = session.stage_blob(b"uncommitted").await.unwrap();
        let key = candidate.record().key().clone();
        let mut batch = RootBatch::new();
        batch
            .expect(build.clone(), None)
            .set_with_retention(build.clone(), key.clone(), Permanent)
            .remove(release.clone());
        let mismatch = session
            .publish_root_batch(vec![candidate], batch)
            .await
            .unwrap();
        assert_eq!(
            mismatch,
            ConditionalPublishResult::RootMismatch {
                name: build.clone(),
                expected: None,
                actual: Some(first.clone()),
            }
        );
        let mut missing = RootBatch::new();
        missing
            .set_with_retention(build.clone(), first.clone(), Permanent)
            .set_with_retention(release.clone(), key.clone(), Evictable);
        assert!(session.publish_root_batch(vec![], missing).await.is_err());
        let mut duplicate = RootBatch::new();
        duplicate
            .set_with_retention(release.clone(), first.clone(), Evictable)
            .remove(release.clone());
        assert!(matches!(
            session.publish_root_batch(vec![], duplicate).await,
            Err(RepositoryError::InvalidInput(_))
        ));
        let snapshot = repo.metadata().snapshot().await.unwrap();
        assert_eq!(snapshot.revision(), commit.revision);
        assert_eq!(snapshot.object(&key).await.unwrap(), None);
        assert_eq!(snapshot.root(&release).await.unwrap(), Some(second));
        assert_eq!(repo.root_retention(&build).await.unwrap(), Some(Evictable));
        assert_eq!(
            repo.root_retention(&release).await.unwrap(),
            Some(Permanent)
        );
        drop(snapshot);

        // A plain update preserves the policy. An explicit one replaces it
        // even at an exact revision, and even for the same object.
        let mut batch = RootBatch::new();
        batch
            .at_revision(commit.revision)
            .set(build.clone(), first.clone())
            .set_with_retention(release.clone(), first.clone(), Evictable);
        let ConditionalPublishResult::Committed(same) =
            session.publish_root_batch(vec![], batch).await.unwrap()
        else {
            panic!("unexpected conflict")
        };
        assert_eq!(same.roots_changed, 1);
        assert_eq!(repo.root_retention(&build).await.unwrap(), Some(Evictable));
        assert_eq!(
            repo.root_retention(&release).await.unwrap(),
            Some(Evictable)
        );

        // A policy-only change on an unchanged target still has to commit.
        let mut batch = RootBatch::new();
        batch
            .expect(build.clone(), Some(first.clone()))
            .set_with_retention(build.clone(), first, Permanent)
            .remove(release.clone());
        let mut stale = batch.clone();
        stale.at_revision(commit.revision);
        assert!(matches!(
            session.publish_root_batch(vec![], stale).await,
            Err(RepositoryError::Metadata(
                casita::experimental::MetadataError::StaleRevision { .. }
            ))
        ));
        assert_eq!(repo.root_retention(&build).await.unwrap(), Some(Evictable));
        let result = session.publish_root_batch(vec![], batch).await.unwrap();
        assert!(matches!(result, ConditionalPublishResult::Committed(_)));
        assert_eq!(repo.root_retention(&build).await.unwrap(), Some(Permanent));
        assert_eq!(repo.root_retention(&release).await.unwrap(), None);
        drop(session);
        flush_repository_leases().await.unwrap();
    }
}

#[tokio::test]
async fn selected_result_survives_removal_and_vacuum_until_deferred_checkout() {
    let source = tempfile::tempdir().unwrap();
    std::fs::write(source.path().join("output"), b"deferred result").unwrap();
    let directory = tempfile::tempdir().unwrap();
    let repo = Repository::local(directory.path()).await.unwrap();
    let session = repo.mutation_session().await.unwrap();
    let result = session
        .import(UnrootedFilesystemImport::new(source.path()))
        .await
        .unwrap();
    let garbage = session.stage_blob(b"unrelated").await.unwrap();
    let unrelated = garbage.record().key().clone();
    let name: RootName = "cache/build".parse().unwrap();
    let mut batch = RootBatch::new();
    batch.set_with_retention(name.clone(), result.clone(), RootRetention::Evictable);
    session
        .publish_root_batch(vec![garbage], batch)
        .await
        .unwrap();
    drop(session);
    let mut hold = repo.owned_retention_hold().await.unwrap();
    let selected = hold.snapshot().root(&name).await.unwrap().unwrap();
    let revision = hold.snapshot().revision();
    assert!(
        repo.remove_root_if_matches(&name, &selected)
            .await
            .unwrap()
            .is_some()
    );
    hold.retain_only([selected.clone()]).await.unwrap();
    assert_eq!(hold.snapshot().revision(), revision);
    assert_eq!(hold.snapshot().root(&name).await.unwrap(), Some(result));
    flush_repository_leases().await.unwrap();
    assert_eq!(repo.vacuum().await.unwrap().removed.logical_objects, 1);
    assert!(matches!(
        hold.retain_only([unrelated]).await,
        Err(RepositoryError::InvalidInput(_))
    ));
    let destination = tempfile::tempdir().unwrap();
    hold.repository()
        .checkout(&selected, destination.path())
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(destination.path().join("output")).unwrap(),
        b"deferred result"
    );
    drop(hold);
    flush_repository_leases().await.unwrap();
    assert_eq!(repo.vacuum().await.unwrap().removed.logical_objects, 2);
}
