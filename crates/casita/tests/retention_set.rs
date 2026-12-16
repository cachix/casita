#![cfg(all(feature = "native", feature = "experimental"))]

use std::collections::BTreeSet;
use std::sync::Arc;

use casita::experimental::{
    BlobId, ClosureStatus, ConditionalPublishResult, DestinationRoot, Digest, FormatError,
    FormatLimits, FormatRegistry, LinkedObject, MemoryBlobStore, MemoryMetadataStore, NamespaceId,
    ObjectFormat, ObjectKey, ObjectRequest, Repository, RepositoryError, RootChange,
    RootExpectation, RootName, TransferOptions, TransferRequest, VerificationContext,
    VerifiedObject, async_trait, decode_object_key, encode_object_key, flush_repository_leases,
    transfer,
};
use casita::import::CasitarImport;
use tokio::io::AsyncReadExt;

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

#[tokio::test]
async fn local_selection_can_shrink_without_changing_the_synced_object() -> TestResult {
    let source = Repository::memory()?;
    let name = RootName::try_from("local/keep")?;
    let session = source.mutation_session().await?;
    let old = session.stage_blob(b"previous").await?;
    let old_key = old.record().key().clone();
    let latest = session.stage_blob(b"current").await?;
    let latest_key = latest.record().key().clone();
    let body = encode_object_key(&old_key);
    let links = BTreeSet::from([latest_key.clone()]);
    let head = session.stage_linked(&links, &body).await?;
    let head_key = head.record().key().clone();
    let mut keep = BTreeSet::from([old_key.clone(), head_key.clone(), old_key.clone()]);
    let full = session.stage_linked(&keep, &[]).await?;
    let full_key = full.record().key().clone();
    let canonical = LinkedObject::encode(full.record().links(), &[])?;
    assert_eq!(full_key, LinkedObject::key(&canonical)?);
    session
        .publish_rooted(
            vec![old, latest, head, full],
            name.clone(),
            full_key.clone(),
        )
        .await?;
    drop(session);
    flush_repository_leases().await?;
    source.collect().await?;
    assert!(
        source
            .retention_hold()
            .await?
            .object(&old_key)
            .await?
            .is_some()
    );

    // Recursive sync copies the required child even when the optional one is
    // also available from the source.
    let peer = Repository::memory()?;
    let copied = transfer(
        &source,
        &peer,
        TransferRequest {
            objects: vec![ObjectRequest {
                key: head_key.clone(),
                recursive: true,
            }],
            roots: vec![DestinationRoot {
                name: RootName::try_from("log/head")?,
                target: head_key.clone(),
            }],
        },
        TransferOptions::default(),
    )
    .await?;
    assert_eq!(copied.progress.published_objects, 2);

    // Exporting the checkpoint alone has the same boundary as recursive sync.
    let (archive, _) = source
        .export_casitar([head_key.clone()], Vec::new(), Default::default())
        .await?;
    let restored = Repository::memory()?;
    let imported = restored
        .import(CasitarImport::new(
            &archive[..],
            [RootName::try_from("restored")?],
        ))
        .await?;
    assert_eq!(imported.records_inserted, 2);

    keep.remove(&old_key);
    let session = source.mutation_session().await?;
    let selection = session.stage_linked(&keep, &[]).await?;
    let current = selection.record().key().clone();
    session
        .publish_rooted(vec![selection], name.clone(), current.clone())
        .await?;
    drop(session);
    assert_ne!(current, full_key);
    flush_repository_leases().await?;
    source.collect().await?;
    for repo in [&source, &peer, &restored] {
        assert!(repo.fsck().await?.is_clean());
        let hold = repo.retention_hold().await?;
        assert!(hold.object(&old_key).await?.is_none());
        assert!(hold.object(&full_key).await?.is_none());
        assert!(hold.object(&latest_key).await?.is_some());
        let (record, mut reader) = hold.open_payload(&head_key).await?.unwrap();
        assert_eq!(record.links(), std::slice::from_ref(&latest_key));
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).await?;
        let (_, body) = LinkedObject::decode(&bytes, 1)?;
        assert_eq!(decode_object_key(body)?, old_key);
    }

    // Promoting a missing reference to a required link cannot move the root.
    keep.insert(old_key.clone());
    let session = source.mutation_session().await?;
    let missing = session.stage_linked(&keep, &[]).await?;
    assert_eq!(missing.record().key(), &full_key);
    assert!(matches!(
        session.publish_rooted(vec![missing], name.clone(), full_key).await,
        Err(RepositoryError::RootNotPublishable {
            status: ClosureStatus::Missing { missing, .. }, ..
        }) if missing == old_key
    ));
    assert_eq!(
        source
            .retention_hold()
            .await?
            .snapshot()
            .root(&name)
            .await?,
        Some(current)
    );
    Ok(())
}

#[tokio::test]
async fn empty_set_keeps_the_name_and_stale_updates_cannot_replace_it() -> TestResult {
    let repo = Repository::memory()?;
    let name = RootName::try_from("local/selection")?;
    let session = repo.mutation_session().await?;
    let item = session.stage_blob(b"item").await?;
    let keep = BTreeSet::from([item.record().key().clone()]);
    let manifest = session.stage_linked(&keep, &[]).await?;
    let new_key = manifest.record().key().clone();
    let other = repo.mutation_session().await?;
    let selection = other.stage_linked(&BTreeSet::new(), &[]).await?;
    let empty = selection.record().key().clone();
    other
        .publish_rooted(vec![selection], name.clone(), empty.clone())
        .await?;
    let result = session
        .publish_if_roots_match(
            vec![item, manifest],
            vec![RootExpectation {
                name: name.clone(),
                target: None,
            }],
            vec![RootChange::Set {
                name: name.clone(),
                target: new_key.clone(),
            }],
        )
        .await?;
    assert!(
        matches!(result, ConditionalPublishResult::RootMismatch { actual: Some(key), .. } if key == empty)
    );
    let hold = repo.retention_hold().await?;
    assert_eq!(hold.snapshot().root(&name).await?, Some(empty.clone()));
    assert!(hold.object(&empty).await?.unwrap().links().is_empty());
    assert!(hold.object(&new_key).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn limits_include_the_linked_framing() -> TestResult {
    let key = ObjectKey::blob(BlobId::new(Digest::hash(b"item")));
    let bytes = LinkedObject::encode(std::slice::from_ref(&key), b"x")?;
    let limit = bytes.len() as u64;
    let repo = Repository::with_formats(
        MemoryBlobStore::new(),
        MemoryMetadataStore::new()?,
        FormatRegistry::builtin(),
        FormatLimits {
            max_links_per_object: 1,
            max_metadata_bytes: limit,
            ..FormatLimits::default()
        },
    );
    let session = repo.mutation_session().await?;
    let mut keep = BTreeSet::from([key]);
    let exact = session.stage_linked(&keep, b"x").await?;
    assert_eq!(exact.record().key(), &LinkedObject::key(&bytes)?);
    assert!(matches!(session.stage_linked(&keep, b"xx").await,
        Err(RepositoryError::Format(FormatError::MetadataLimit { limit: actual })) if actual == limit));
    keep.insert(ObjectKey::blob(BlobId::new(Digest::hash(b"another"))));
    assert!(matches!(
        session.stage_linked(&keep, &[]).await,
        Err(RepositoryError::Format(FormatError::LinkLimit {
            actual: 2,
            limit: 1
        }))
    ));
    Ok(())
}

#[tokio::test]
async fn custom_verifier_cannot_silently_drop_retained_links() -> TestResult {
    struct NoLinks(NamespaceId);
    #[async_trait]
    impl ObjectFormat for NoLinks {
        fn namespace(&self) -> &NamespaceId {
            &self.0
        }
        async fn verify(
            &self,
            mut context: VerificationContext<'_>,
            limits: &FormatLimits,
        ) -> Result<VerifiedObject, FormatError> {
            context
                .read_to_end_bounded(limits.max_metadata_bytes)
                .await?;
            context.finish(Vec::new())
        }
    }

    let format = NoLinks(casita::experimental::LINKED_OBJECT_NAMESPACE.parse()?);
    let repo = Repository::with_formats(
        MemoryBlobStore::new(),
        MemoryMetadataStore::new()?,
        FormatRegistry::new([Arc::new(format) as Arc<dyn ObjectFormat>])?,
        FormatLimits::default(),
    );
    let keep = BTreeSet::from([ObjectKey::blob(BlobId::new(Digest::hash(b"item")))]);
    let session = repo.mutation_session().await?;
    assert!(matches!(
        session.stage_linked(&keep, &[]).await,
        Err(RepositoryError::Format(FormatError::RecordMismatch(_)))
    ));
    Ok(())
}
