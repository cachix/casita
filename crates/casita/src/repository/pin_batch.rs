//! Test-only batching for the RustFS import probe. Give each consecutive
//! group of file slots one rendezvous at the existing pin queue.
use std::cell::Cell;
use std::sync::Arc;
use tokio::sync::watch;

type Member = Arc<watch::Sender<()>>;

tokio::task_local! {
    static COUNTS: Cell<(usize, usize)>;
    static MEMBER: Cell<Option<Member>>;
}

pub(crate) async fn run<F: Future>(import: F) -> (F::Output, usize, usize) {
    COUNTS
        .scope(Cell::default(), async {
            let result = import.await;
            let (queued, waits) = COUNTS.with(Cell::get);
            (result, queued, waits)
        })
        .await
}

// The page has a known end, so the final partial group never waits for a
// nonexistent file. A later group can start while earlier uploads finish.
// No slot can depend on a later group to release a permit or a ledger lock.
pub(crate) fn slots(entries: usize, width: usize) -> impl Iterator<Item = Member> {
    let count = if COUNTS.try_with(|_| ()).is_ok() {
        entries
    } else {
        0
    };
    (0..count).step_by(width).flat_map(move |start| {
        let sender = Arc::new(watch::channel(()).0);
        std::iter::repeat_n(sender, width.min(count - start))
    })
}

pub(crate) async fn file<F: Future>(member: Option<Member>, ingest: F) -> F::Output {
    match member {
        Some(sender) => MEMBER.scope(Cell::new(Some(sender)), ingest).await,
        None => ingest.await,
    }
}

pub(crate) fn active() -> bool {
    MEMBER.try_with(|_| ()).is_ok()
}

// Empty files, streams and duplicate hits leave before waiting on any
// upload resource. Failed opens and cancelled futures drop their sender.
pub(crate) fn leave() {
    drop(MEMBER.try_with(Cell::take));
}

// Each live request already has a weak entry in DataPinLease's pending set.
// Let the normal leader take their union, with its usual refusal fallback.
// No caller owns the protection gate while waiting for sibling identities.
pub(crate) async fn queued() {
    let Ok(Some(sender)) = MEMBER.try_with(Cell::take) else {
        return;
    };
    let wait = Arc::strong_count(&sender) > 1;
    COUNTS.with(|counts| {
        let (queued, waits) = counts.get();
        counts.set((queued + 1, waits + usize::from(wait)));
    });
    if wait {
        let mut closed = sender.subscribe();
        drop(sender);
        let _ = closed.changed().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blob::BlobStore;
    use crate::metadata::{DataPin, DataPinLease, MemoryPinStore, PinResource, PinScope, PinStore};
    use std::collections::BTreeSet;

    async fn staging(store: &Arc<MemoryPinStore>) -> DataPinLease {
        DataPinLease::acquire(
            store.clone(),
            DataPin {
                scope: PinScope::Staging,
                catalog: None,
                resources: BTreeSet::new(),
            },
        )
        .await
        .unwrap()
    }

    fn path(name: &str) -> BTreeSet<PinResource> {
        BTreeSet::from([PinResource::StorageObject(name.into())])
    }

    #[tokio::test]
    async fn partial_group_unblocks_on_cancellation_and_drops_cancelled_identity() {
        let store = Arc::new(MemoryPinStore::default());
        let pin = staging(&store).await;
        let before = store.inventory().await.unwrap().revision;
        let ((), queued, waits) = run(async {
            let mut members = slots(3, 16);
            let mut live = Box::pin(file(members.next(), pin.try_protect(path("live"))));
            let mut cancelled = Box::pin(file(members.next(), pin.try_protect(path("cancelled"))));
            let failed_open = members.next();
            assert!(futures::poll!(&mut live).is_pending());
            assert!(futures::poll!(&mut cancelled).is_pending());
            drop(cancelled);
            assert!(futures::poll!(&mut live).is_pending());
            assert_eq!(store.inventory().await.unwrap().revision, before);
            drop(failed_open);
            assert!(live.await.unwrap());
        })
        .await;
        assert_eq!((queued, waits), (2, 2));
        let inventory = store.inventory().await.unwrap();
        assert_eq!(inventory.revision, before + 1);
        assert_eq!(inventory.pins[pin.token()].resources, path("live"));
    }

    #[tokio::test]
    async fn claimed_member_does_not_block_its_sibling() {
        let store = Arc::new(MemoryPinStore::default());
        let pin = staging(&store).await;
        let revision = store.inventory().await.unwrap().revision;
        let claim = store
            .claim_deletions(revision, path("busy"))
            .await
            .unwrap()
            .unwrap();
        let ((busy, free), queued, waits) = run(async {
            let mut members = slots(2, 2);
            tokio::join!(
                file(members.next(), pin.try_protect(path("busy"))),
                file(members.next(), pin.try_protect(path("free")))
            )
        })
        .await;
        assert!(!busy.unwrap() && free.unwrap());
        assert_eq!((queued, waits), (2, 1));
        assert_eq!(
            store.inventory().await.unwrap().pins[pin.token()].resources,
            path("free")
        );
        store.finish_deletions(&claim).await.unwrap();
    }

    #[tokio::test]
    async fn one_permit_serves_a_whole_batch_before_upload() {
        let ledger = Arc::new(MemoryPinStore::default());
        let pin = staging(&ledger).await;
        let store = crate::ChunkedBlobStore::new(
            Arc::new(object_store::memory::InMemory::new()),
            "payloads".into(),
            crate::blob::DEFAULT_AVG_CHUNK_SIZE,
        )
        .with_chunk_memory_budget_bytes(1);
        let _batch = store.begin_pinned_batch(pin.clone()).unwrap();
        let before = ledger.inventory().await.unwrap().revision;
        let ((), queued, waits) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            run(async {
                let mut members = slots(3, 3);
                let first = file(members.next(), store.put_slice(b"one"));
                let second = file(members.next(), store.put_slice(b"two"));
                let third = file(members.next(), store.put_slice(b"three"));
                tokio::try_join!(first, second, third).unwrap();
            }),
        )
        .await
        .expect("admission held the only upload permit");
        assert_eq!((queued, waits), (3, 2));
        assert_eq!(ledger.inventory().await.unwrap().revision, before + 1);
    }
}
