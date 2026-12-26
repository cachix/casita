use super::*;
use crate::metadata::{MemoryMetadataStore, PinResource, PinStore};
use crate::{
    MemoryBlobStore, MetadataChange, MetadataCheck, MetadataCommitResult, MetadataKey, NamespaceId,
};
use futures::stream::BoxStream;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Clone, Copy)]
enum Failure {
    Fenced,
    Mixed,
    StaleWithNewShard,
    CommitThenTransient,
}

struct Script {
    remaining: AtomicUsize,
    attempts: AtomicUsize,
    root_reads: AtomicUsize,
    failure: Failure,
    payload: Mutex<Option<BlobId>>,
    repoint: Mutex<Option<(RootName, ObjectKey)>>,
    pause: Option<Arc<publication::MaintenancePause>>,
}

#[derive(Clone)]
struct RetryStore {
    records: bool,
    retention: bool,
    inner: MemoryMetadataStore,
    script: Arc<Script>,
}

// Each revision needs a different immutable shard for lazy root lookups.
struct ShardedSnapshot {
    inner: Arc<dyn MetadataSnapshot>,
    shard: PinResource,
    pins: Arc<dyn PinStore>,
    script: Arc<Script>,
}

#[async_trait]
impl MetadataSnapshot for ShardedSnapshot {
    fn revision(&self) -> crate::RepositoryRevision {
        self.inner.revision()
    }

    fn generation(&self) -> Result<u64, MetadataError> {
        self.inner.generation()
    }

    fn retention_resources(&self) -> BTreeSet<PinResource> {
        BTreeSet::from([self.shard.clone()])
    }

    async fn root(&self, name: &RootName) -> Result<Option<ObjectKey>, MetadataError> {
        let inventory = self.pins.inventory().await?;
        assert!(
            inventory
                .pins
                .values()
                .any(|pin| pin.resources.contains(&self.shard)),
            "unprotected root lookup in {:?}",
            self.shard
        );
        self.script.root_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.root(name).await
    }

    async fn object(&self, key: &ObjectKey) -> Result<Option<ObjectRecord>, MetadataError> {
        self.inner.object(key).await
    }

    fn objects(&self) -> BoxStream<'static, Result<ObjectRecord, MetadataError>> {
        self.inner.objects()
    }

    fn roots(&self) -> BoxStream<'static, Result<crate::RootRecord, MetadataError>> {
        self.inner.roots()
    }
}

#[async_trait]
impl MetadataStore for RetryStore {
    fn supports_root_retention(&self) -> bool {
        self.retention
    }

    fn supports_metadata_records(&self) -> bool {
        self.records
    }

    async fn commit_checked(
        &self,
        mutation: MetadataMutation,
    ) -> Result<CommitResult, MetadataError> {
        assert!(self.records);
        self.inner.commit_checked(mutation).await
    }

    async fn try_collection_lease(
        &self,
    ) -> Result<Option<crate::metadata::RepositoryLease>, MetadataError> {
        self.inner.try_collection_lease().await
    }

    fn coordinates_payload_catalog(&self) -> bool {
        matches!(self.script.failure, Failure::StaleWithNewShard)
            || self.inner.coordinates_payload_catalog()
    }

    async fn pin_store(&self) -> Result<Arc<dyn PinStore>, MetadataError> {
        self.inner.pin_store().await
    }

    async fn snapshot(&self) -> Result<Arc<dyn MetadataSnapshot>, MetadataError> {
        let inner = self.inner.snapshot().await?;
        if !matches!(self.script.failure, Failure::StaleWithNewShard) {
            return Ok(inner);
        }
        Ok(Arc::new(ShardedSnapshot {
            shard: PinResource::MetadataObject(format!("roots-{}", inner.revision())),
            inner,
            pins: self.pin_store().await?,
            script: self.script.clone(),
        }))
    }

    async fn commit(
        &self,
        expected: &crate::RepositoryRevision,
        mutation: MetadataMutation,
    ) -> Result<CommitResult, MetadataError> {
        let attempt = self.script.attempts.fetch_add(1, Ordering::SeqCst);
        let payload = *self.script.payload.lock().unwrap();
        if let Some(payload) = payload {
            assert!(
                self.pin_store()
                    .await?
                    .inventory()
                    .await?
                    .pins
                    .values()
                    .any(|pin| pin.resources.contains(&PinResource::Blob(payload))),
                "staging protection lost between attempts"
            );
        }
        if self
            .script
            .remaining
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            if let Some(pause) = &self.script.pause {
                pause.reached.notify_one();
                pause.resume.notified().await;
            }
            let repoint = self.script.repoint.lock().unwrap().take();
            if let Some((name, key)) = repoint {
                let mut competing = MetadataMutation::new();
                competing.set_root(name, key);
                self.inner.commit(expected, competing).await?;
            }
            return match self.script.failure {
                Failure::Fenced => Err(MetadataError::MaintenanceFenced),
                Failure::Mixed if attempt.is_multiple_of(2) => {
                    Err(MetadataError::MaintenanceFenced)
                }
                Failure::Mixed | Failure::StaleWithNewShard => {
                    let result = self.inner.commit(expected, MetadataMutation::new()).await?;
                    Err(MetadataError::StaleRevision {
                        expected: *expected,
                        actual: result.revision,
                    })
                }
                Failure::CommitThenTransient => {
                    self.inner.commit(expected, mutation).await?;
                    Err(MetadataError::Transient("commit response lost".into()))
                }
            };
        }
        self.inner.commit(expected, mutation).await
    }
}

fn repository(
    failure: Failure,
    failures: usize,
    pause: Option<Arc<publication::MaintenancePause>>,
) -> Repository<MemoryBlobStore, RetryStore> {
    Repository::new(
        MemoryBlobStore::new(),
        retry_store(failure, failures, pause),
    )
}

fn retry_store(
    failure: Failure,
    failures: usize,
    pause: Option<Arc<publication::MaintenancePause>>,
) -> RetryStore {
    RetryStore {
        records: false,
        retention: false,
        inner: MemoryMetadataStore::new().unwrap(),
        script: Arc::new(Script {
            remaining: AtomicUsize::new(failures),
            attempts: AtomicUsize::new(0),
            root_reads: AtomicUsize::new(0),
            failure,
            payload: Mutex::new(None),
            repoint: Mutex::new(None),
            pause,
        }),
    }
}

#[tokio::test]
async fn checked_commit_pins_the_new_root_shard_after_a_stale_revision() {
    let repository = repository(Failure::StaleWithNewShard, 1, None);
    let name = RootName::try_from("watched").unwrap();
    let outcome = repository
        .commit_metadata(
            vec![MetadataCheck::Root {
                name: name.clone(),
                expected: None,
            }],
            vec![MetadataChange::RemoveRoot { name }],
        )
        .await
        .unwrap();
    assert!(matches!(outcome, MetadataCommitResult::Committed { .. }));
    let script = &repository.state.script;
    assert_eq!(script.attempts.load(Ordering::SeqCst), 2);
    assert_eq!(script.root_reads.load(Ordering::SeqCst), 2);
    crate::flush_repository_leases().await.unwrap();
    let pins = repository.state.pin_store().await.unwrap();
    assert!(pins.inventory().await.unwrap().pins.is_empty());
}

#[tokio::test(start_paused = true)]
async fn checked_commit_rechecks_in_caller_order_after_a_competing_write() {
    for records in [false, true] {
        let mut store = retry_store(Failure::Fenced, 0, None);
        store.records = records;
        let repository = Repository::new(MemoryBlobStore::new(), store);
        let session = repository.mutation_session().await.unwrap();
        let blob = session.stage_blob(b"unrooted").await.unwrap();
        let key = blob.record().key().clone();
        session.publish_unrooted(vec![blob]).await.unwrap();
        drop(session);

        // A rootless target forces even a record-capable store through
        // pinned publication. Change a watched value before that commit.
        let watched = RootName::try_from("a").unwrap();
        let destination = RootName::try_from("z").unwrap();
        let script = &repository.state.script;
        script.remaining.store(1, Ordering::SeqCst);
        *script.repoint.lock().unwrap() = Some((watched.clone(), key.clone()));
        let absent = |name| MetadataCheck::Root {
            name,
            expected: None,
        };
        let outcome = repository
            .commit_metadata(
                vec![
                    absent(destination.clone()),
                    absent(watched.clone()),
                    absent(watched.clone()),
                ],
                vec![MetadataChange::SetRoot {
                    name: destination.clone(),
                    target: key.clone(),
                }],
            )
            .await
            .unwrap();
        assert_eq!(outcome, MetadataCommitResult::Conflict { check_index: 1 });
        let snapshot = repository.state.snapshot().await.unwrap();
        assert_eq!(snapshot.root(&watched).await.unwrap(), Some(key));
        assert_eq!(snapshot.root(&destination).await.unwrap(), None);
    }
}

#[tokio::test]
async fn checked_commit_rejects_record_operations_before_comparing_roots() {
    let repository = repository(Failure::Fenced, 0, None);
    let name = RootName::try_from("absent").unwrap();
    let mismatch = MetadataCheck::Root {
        name: name.clone(),
        expected: Some(ObjectKey::blob(BlobId::new(crate::Digest::hash(b"absent")))),
    };
    let key = MetadataKey::new(NamespaceId::try_from("test.v1").unwrap(), "k");
    for (checks, changes) in [
        (
            vec![
                mismatch.clone(),
                MetadataCheck::Record {
                    key: key.clone(),
                    expected: None,
                },
            ],
            vec![],
        ),
        (vec![mismatch], vec![MetadataChange::Delete { key }]),
    ] {
        assert!(matches!(
            repository.commit_metadata(checks, changes).await,
            Err(RepositoryError::Metadata(
                MetadataError::UnsupportedMetadata
            ))
        ));
    }
    let remove = MetadataChange::RemoveRoot { name };
    assert!(matches!(
        repository
            .commit_metadata(vec![], vec![remove.clone(), remove])
            .await,
        Err(RepositoryError::Metadata(MetadataError::InvalidMetadata(_)))
    ));
    assert_eq!(repository.state.script.attempts.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn maintenance_retries_keep_staging_and_exact_revision() {
    let repository = repository(Failure::Fenced, 3, None);
    let session = repository.mutation_session().await.unwrap();
    let object = session.stage_blob(b"protected retries").await.unwrap();
    *repository.state.script.payload.lock().unwrap() = Some(object.record().payload());
    let key = object.record().key().clone();
    let revision = repository.state.snapshot().await.unwrap().revision();
    session
        .publish_at_revision(revision, vec![object], vec![])
        .await
        .unwrap();
    assert_eq!(repository.state.script.attempts.load(Ordering::SeqCst), 4);
    assert!(
        repository
            .state
            .snapshot()
            .await
            .unwrap()
            .object(&key)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test(start_paused = true)]
async fn maintenance_and_stale_revision_share_one_attempt_budget() {
    let repository = repository(Failure::Mixed, usize::MAX, None);
    let session = repository.mutation_session().await.unwrap();
    let object = session.stage_blob(b"bounded retries").await.unwrap();
    *repository.state.script.payload.lock().unwrap() = Some(object.record().payload());
    assert!(matches!(
        session.publish_unrooted(vec![object]).await,
        Err(RepositoryError::Metadata(
            MetadataError::StaleRevision { .. }
        ))
    ));
    assert_eq!(repository.state.script.attempts.load(Ordering::SeqCst), 32);
    drop(session);
    crate::flush_repository_leases().await.unwrap();
    assert!(
        repository
            .state
            .pin_store()
            .await
            .unwrap()
            .inventory()
            .await
            .unwrap()
            .pins
            .is_empty()
    );
}

#[tokio::test(start_paused = true)]
async fn retry_window_does_not_start_an_attempt_after_its_deadline() {
    let mut budget = publication::PublicationRetry::new();
    tokio::time::advance(std::time::Duration::from_secs(30)).await;
    assert!(!budget.wait().await);
}

#[tokio::test(start_paused = true)]
async fn ambiguous_commit_is_not_replayed() {
    let repository = repository(Failure::CommitThenTransient, 1, None);
    let session = repository.mutation_session().await.unwrap();
    let object = session.stage_blob(b"acknowledgment lost").await.unwrap();
    let key = object.record().key().clone();
    assert!(matches!(
        session.publish_unrooted(vec![object]).await,
        Err(RepositoryError::Metadata(MetadataError::Transient(_)))
    ));
    assert_eq!(repository.state.script.attempts.load(Ordering::SeqCst), 1);
    assert!(
        repository
            .state
            .snapshot()
            .await
            .unwrap()
            .object(&key)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test(start_paused = true)]
async fn maintenance_retry_rechecks_original_root_expectation() {
    let repository = repository(Failure::Fenced, 0, None);
    let session = repository.mutation_session().await.unwrap();
    let first = session.stage_blob(b"first").await.unwrap();
    let second = session.stage_blob(b"second").await.unwrap();
    let name = RootName::try_from("main").unwrap();
    let first_key = first.record().key().clone();
    let second_key = second.record().key().clone();
    session
        .publish(
            vec![first, second],
            vec![RootChange::Set {
                name: name.clone(),
                target: first_key.clone(),
            }],
        )
        .await
        .unwrap();
    repository.state.script.remaining.store(1, Ordering::SeqCst);
    *repository.state.script.repoint.lock().unwrap() = Some((name.clone(), second_key.clone()));
    let candidate = session.stage_blob(b"candidate").await.unwrap();
    let key = candidate.record().key().clone();
    let result = session
        .publish_if_roots_match(
            vec![candidate],
            vec![RootExpectation {
                name: name.clone(),
                target: Some(first_key.clone()),
            }],
            vec![RootChange::Set {
                name: name.clone(),
                target: key.clone(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        result,
        ConditionalPublishResult::RootMismatch {
            name,
            expected: Some(first_key),
            actual: Some(second_key)
        }
    );
    assert_eq!(repository.state.script.attempts.load(Ordering::SeqCst), 2);
    assert!(
        repository
            .state
            .snapshot()
            .await
            .unwrap()
            .object(&key)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn cancelled_maintenance_attempt_keeps_protection_until_it_settles() {
    let pause = Arc::new(publication::MaintenancePause::default());
    let repository = Arc::new(repository(Failure::Fenced, 1, Some(pause.clone())));
    let owner = repository.clone();
    let task = tokio::spawn(async move {
        let session = owner.mutation_session().await.unwrap();
        let object = session.stage_blob(b"cancelled attempt").await.unwrap();
        *owner.state.script.payload.lock().unwrap() = Some(object.record().payload());
        session.publish_unrooted(vec![object]).await
    });
    pause.reached.notified().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let pins = repository.state.pin_store().await.unwrap();
    assert!(!pins.inventory().await.unwrap().pins.is_empty());
    pause.resume.notify_one();
    crate::flush_repository_leases().await.unwrap();
    assert!(pins.inventory().await.unwrap().pins.is_empty());
    assert_eq!(repository.state.script.attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn collection_preserves_staged_payload_during_maintenance_refusal() {
    let pause = Arc::new(publication::MaintenancePause::default());
    let repository = Arc::new(repository(Failure::Fenced, 1, Some(pause.clone())));
    let owner = repository.clone();
    let task = tokio::spawn(async move {
        let session = owner.mutation_session().await.unwrap();
        let object = session.stage_blob(b"concurrent collection").await.unwrap();
        let key = object.record().key().clone();
        *owner.state.script.payload.lock().unwrap() = Some(object.record().payload());
        session
            .publish_rooted(
                vec![object],
                RootName::try_from("main").unwrap(),
                key.clone(),
            )
            .await
            .unwrap();
        key
    });
    pause.reached.notified().await;
    repository.collect().await.unwrap();
    pause.resume.notify_one();
    let key = task.await.unwrap();
    *repository.state.script.payload.lock().unwrap() = None;
    repository.collect().await.unwrap();
    let (_, mut read) = repository.open_payload(&key).await.unwrap().unwrap();
    let mut bytes = Vec::new();
    read.read_to_end(&mut bytes).await.unwrap();
    assert_eq!(bytes, b"concurrent collection");
}

#[tokio::test(start_paused = true)]
async fn conditional_retention_requires_backend_support_and_survives_retries() {
    for supported in [false, true] {
        let mut store = retry_store(Failure::Mixed, 2, None);
        store.retention = supported;
        let repo = Repository::new(MemoryBlobStore::new(), store);
        let session = repo.mutation_session().await.unwrap();
        let blob = session.stage_blob(b"retry").await.unwrap();
        let target = blob.record().key().clone();
        let name = RootName::try_from("cache/retry").unwrap();
        let mut batch = RootBatch::new();
        batch.expect(name.clone(), None).set_with_retention(
            name.clone(),
            target,
            RootRetention::Evictable,
        );
        let outcome = session.publish_root_batch(vec![blob], batch).await;
        let attempts = repo.state.script.attempts.load(Ordering::SeqCst);
        if supported {
            assert!(matches!(
                outcome,
                Ok(ConditionalPublishResult::Committed(_))
            ));
            assert_eq!(attempts, 3);
            assert_eq!(
                repo.root_retention(&name).await.unwrap(),
                Some(RootRetention::Evictable)
            );
        } else {
            assert!(matches!(
                outcome,
                Err(RepositoryError::Metadata(
                    MetadataError::UnsupportedMetadata
                ))
            ));
            assert_eq!(attempts, 0);
            assert_eq!(repo.root_retention(&name).await.unwrap(), None);
        }
    }
}
