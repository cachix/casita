//! Test-only batching for the RustFS import probe. Give each consecutive
//! group of file slots one rendezvous at the existing pin queue.
use std::cell::{Cell, RefCell};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

pub(crate) const BOUND_MS: u64 = 4;

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Mode {
    Batch,
    Uniform,
    Bounded,
}

#[derive(Default)]
pub(crate) struct Counts {
    pub(crate) queued: usize,
    pub(crate) waits: usize,
    pub(crate) timeouts: usize,
    pub(crate) bypasses: usize,
}

pub(crate) struct Group {
    done: watch::Sender<()>,
    deadline: Option<OnceLock<Instant>>,
}

type Member = Arc<Group>;

tokio::task_local! {
    static MODE: Mode;
    static COUNTS: RefCell<Counts>;
    static MEMBER: Cell<Option<Member>>;
}

pub(crate) async fn run<F: Future>(mode: Mode, import: F) -> (F::Output, Counts) {
    COUNTS
        .scope(RefCell::default(), async {
            let result = MODE.scope(mode, import).await;
            (result, COUNTS.with(RefCell::take))
        })
        .await
}

// The page has a known end, so the final partial group never waits for a
// nonexistent file. A later group can start while earlier uploads finish.
// No slot can depend on a later group to release a permit or a ledger lock.
pub(crate) fn slots<T>(
    entries: &[T],
    width: usize,
    size: impl Fn(&T) -> Option<u64>,
) -> std::vec::IntoIter<Option<Member>> {
    let Ok(mode) = MODE.try_with(|mode| *mode) else {
        return Vec::new().into_iter();
    };
    let mut members = Vec::with_capacity(entries.len());
    let small = 1..crate::blob::DEFAULT_AVG_CHUNK_SIZE as u64 / 2;
    for group in entries.chunks(width) {
        // Preserve the original boundaries. Skipping individual entries could
        // leave a waiter depending on a file still queued behind its slot.
        let eligible = mode == Mode::Batch
            || (group.len() > 1
                && group
                    .iter()
                    .all(|entry| size(entry).is_some_and(|n| small.contains(&n))));
        let sender = eligible.then(|| {
            Arc::new(Group {
                done: watch::channel(()).0,
                deadline: (mode == Mode::Bounded).then(OnceLock::new),
            })
        });
        members.extend(std::iter::repeat_n(sender, group.len()));
    }
    members.into_iter()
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
    COUNTS.with(|counts| counts.borrow_mut().queued += 1);
    if Arc::strong_count(&sender) == 1 {
        return;
    }
    // Start the group's single deadline on the first enqueue. A late
    // sibling cannot extend the wait, even if the first caller cancels.
    let deadline = if let Some(limit) = &sender.deadline {
        let now = Instant::now();
        let end = *limit.get_or_init(|| now + Duration::from_millis(BOUND_MS));
        if end <= now {
            COUNTS.with(|counts| counts.borrow_mut().bypasses += 1);
            return;
        }
        Some(end)
    } else {
        None
    };
    let mut closed = sender.done.subscribe();
    drop(sender);
    COUNTS.with(|counts| counts.borrow_mut().waits += 1);
    super::slow_reader::wait(async {
        if let Some(end) = deadline {
            if tokio::time::timeout_at(end, closed.changed())
                .await
                .is_err()
            {
                COUNTS.with(|counts| counts.borrow_mut().timeouts += 1);
            }
        } else {
            let _ = closed.changed().await;
        }
    })
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blob::BlobStore;
    use crate::metadata::{DataPin, DataPinLease, MemoryPinStore, PinResource, PinScope, PinStore};
    use std::collections::BTreeSet;

    #[tokio::test]
    async fn uniform_groups_keep_boundaries_and_skip_unknown_or_streaming_entries() {
        let limit = crate::blob::DEFAULT_AVG_CHUNK_SIZE as u64 / 2;
        let sizes = [
            Some(1),
            Some(limit - 1),
            Some(1),
            Some(limit),
            Some(0),
            Some(1),
            None,
            Some(1),
            Some(2),
            Some(3),
            Some(4),
        ];
        let ((), counts) = run(Mode::Uniform, async {
            let groups: Vec<_> = slots(&sizes, 2, |n| *n).collect();
            assert_eq!(
                groups.iter().map(Option::is_some).collect::<Vec<_>>(),
                [
                    true, true, false, false, false, false, false, false, true, true, false
                ]
            );
            let mut members = groups.into_iter();
            let first = file(members.next().unwrap(), queued());
            let second = file(members.next().unwrap(), queued());
            // The later eligible group has not started yet.
            tokio::join!(first, second);
            file(members.next().unwrap(), async { assert!(!active()) }).await;
            assert!(slots(&sizes, 1, |n| *n).all(|member| member.is_none()));
        })
        .await;
        assert_eq!((counts.queued, counts.waits), (2, 1));
    }

    #[tokio::test]
    async fn file_growing_to_streaming_size_releases_the_waiter() {
        let ((), counts) = run(Mode::Uniform, async {
            let mut group = slots(&[1; 2], 2, |_| Some(1));
            let mut waiting = Box::pin(file(group.next().unwrap(), queued()));
            assert!(futures::poll!(&mut waiting).is_pending());
            let store = crate::ChunkedBlobStore::new(
                Arc::new(object_store::memory::InMemory::new()),
                "payloads".into(),
                crate::blob::DEFAULT_AVG_CHUNK_SIZE,
            );
            let bytes = vec![1; crate::blob::DEFAULT_AVG_CHUNK_SIZE as usize / 2];
            file(group.next().unwrap(), store.put_slice(&bytes))
                .await
                .unwrap();
            waiting.await;
        })
        .await;
        assert_eq!((counts.queued, counts.waits), (1, 1));
    }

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

    #[tokio::test(start_paused = true)]
    async fn deadline_survives_cancellation_and_does_not_restart_for_late_members() {
        let ((), counts) = run(Mode::Bounded, async {
            let mut group = slots(&[1; 4], 4, |_| Some(1)).flatten();
            let mut first = Box::pin(file(group.next(), queued()));
            let mut second = Box::pin(file(group.next(), queued()));
            // Time spent opening the files is outside the budget.
            tokio::time::advance(Duration::from_secs(1)).await;
            assert!(futures::poll!(&mut first).is_pending());
            tokio::time::advance(Duration::from_millis(BOUND_MS - 1)).await;
            assert!(futures::poll!(&mut second).is_pending());
            drop(first);
            tokio::time::timeout(Duration::from_millis(3), second)
                .await
                .expect("second member started its own deadline");
            let late = Box::pin(file(group.next(), queued()));
            assert!(futures::poll!(late).is_ready());
            file(group.next(), queued()).await;
        })
        .await;
        assert_eq!(
            (
                counts.queued,
                counts.waits,
                counts.timeouts,
                counts.bypasses
            ),
            (4, 2, 1, 1)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn timeout_admits_ready_identities_and_the_late_file_still_gets_protection() {
        let store = Arc::new(MemoryPinStore::default());
        let pin = staging(&store).await;
        let ((), counts) = run(Mode::Bounded, async {
            let mut group = slots(&[1; 2], 2, |_| Some(1)).flatten();
            let ready = file(group.next(), pin.try_protect(path("ready")));
            let slow = file(group.next(), pin.try_protect(path("slow")));
            assert!(
                tokio::time::timeout(Duration::from_secs(1), ready)
                    .await
                    .unwrap()
                    .unwrap()
            );
            assert_eq!(
                store.inventory().await.unwrap().pins[pin.token()].resources,
                path("ready")
            );
            assert!(slow.await.unwrap());
        })
        .await;
        assert_eq!((counts.waits, counts.timeouts), (1, 1));
        assert_eq!(
            store.inventory().await.unwrap().pins[pin.token()].resources,
            &path("ready") | &path("slow")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn completed_group_does_not_wait_for_its_deadline() {
        let started = Instant::now();
        let ((), counts) = run(Mode::Bounded, async {
            let mut group = slots(&[1; 2], 2, |_| Some(1)).flatten();
            tokio::join!(file(group.next(), queued()), file(group.next(), queued()));
        })
        .await;
        assert_eq!(Instant::now(), started);
        assert_eq!((counts.waits, counts.timeouts, counts.bypasses), (1, 0, 0));
    }

    #[tokio::test]
    async fn partial_group_unblocks_on_cancellation_and_drops_cancelled_identity() {
        let store = Arc::new(MemoryPinStore::default());
        let pin = staging(&store).await;
        let before = store.inventory().await.unwrap().revision;
        let ((), counts) = run(Mode::Batch, async {
            let mut members = slots(&[1; 3], 16, |_| Some(1)).flatten();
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
        assert_eq!((counts.queued, counts.waits), (2, 2));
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
        let ((busy, free), counts) = run(Mode::Batch, async {
            let mut members = slots(&[1; 2], 2, |_| Some(1)).flatten();
            tokio::join!(
                file(members.next(), pin.try_protect(path("busy"))),
                file(members.next(), pin.try_protect(path("free")))
            )
        })
        .await;
        assert!(!busy.unwrap() && free.unwrap());
        assert_eq!((counts.queued, counts.waits), (2, 1));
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
        let ((), counts) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            run(Mode::Batch, async {
                let mut members = slots(&[1; 3], 3, |_| Some(1)).flatten();
                let first = file(members.next(), store.put_slice(b"one"));
                let second = file(members.next(), store.put_slice(b"two"));
                let third = file(members.next(), store.put_slice(b"three"));
                tokio::try_join!(first, second, third).unwrap();
            }),
        )
        .await
        .expect("admission held the only upload permit");
        assert_eq!((counts.queued, counts.waits), (3, 2));
        assert_eq!(ledger.inventory().await.unwrap().revision, before + 1);
    }
}
