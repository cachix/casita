//! Test-only staging experiment. Keep the queue, gate and durable admission
//! protocol identical across cases. No production timer or configuration.
use super::{PinResource, PinScope};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

#[derive(Default)]
pub(in crate::metadata) struct Window {
    delay: Duration,
    waits: AtomicU64,
    batches: AtomicU64,
    chunk_only: AtomicU64,
    chunks: AtomicU64,
    edits: Mutex<BTreeMap<String, u64>>,
}

tokio::task_local! {
    static WINDOW: Arc<Window>;
}

impl Window {
    pub(in crate::metadata) fn new(delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            delay,
            ..Default::default()
        })
    }

    pub(in crate::metadata) async fn run<F: Future>(self: &Arc<Self>, future: F) -> F::Output {
        WINDOW.scope(self.clone(), future).await
    }

    // Only the acquisition needs the task local. Any task sharing this pin can
    // lead a batch, including a background pack writer protecting a path.
    pub(super) fn capture(scope: &PinScope) -> Option<Arc<Self>> {
        if *scope == PinScope::Staging {
            WINDOW.try_with(Arc::clone).ok()
        } else {
            None
        }
    }

    pub(super) fn deadline(&self, request: &BTreeSet<PinResource>) -> Option<Instant> {
        (!self.delay.is_zero() && request.iter().any(is_chunk)).then(|| Instant::now() + self.delay)
    }

    // A previous ledger write can absorb the whole window.
    pub(super) async fn wait(&self, deadline: Instant) {
        if deadline > Instant::now() {
            self.waits.fetch_add(1, Relaxed);
            tokio::time::sleep_until(deadline).await;
        }
    }

    pub(super) fn edit(&self, kind: &str) {
        *self
            .edits
            .lock()
            .unwrap()
            .entry(kind.to_owned())
            .or_default() += 1;
    }

    pub(in crate::metadata) fn edits(&self) -> BTreeMap<String, u64> {
        self.edits.lock().unwrap().clone()
    }

    pub(super) fn record(&self, batch: &BTreeSet<PinResource>) {
        // Count each confirmed edit once, including batches with mixed identities.
        let kinds = batch
            .iter()
            .map(|resource| match resource {
                PinResource::Chunk(_) => "chunk",
                PinResource::Blob(_) => "blob",
                PinResource::Object(_) => "object",
                PinResource::Catalog(_) => "catalog",
                PinResource::MetadataObject(_) => "metadata",
                PinResource::StorageObject(path) => path
                    .rsplit_once("/b3/")
                    .and_then(|(prefix, _)| prefix.rsplit('/').next())
                    .unwrap_or("storage"),
            })
            .collect::<BTreeSet<_>>();
        self.edit(&kinds.into_iter().collect::<Vec<_>>().join("+"));
        let chunks = batch.iter().filter(|r| is_chunk(r)).count() as u64;
        if chunks != 0 {
            // Mixed batches would still have to admit the other resources.
            if chunks == batch.len() as u64 {
                self.chunk_only.fetch_add(1, Relaxed);
            }
            self.batches.fetch_add(1, Relaxed);
            self.chunks.fetch_add(chunks, Relaxed);
        }
    }

    pub(in crate::metadata) fn chunk_only_batches(&self) -> u64 {
        self.chunk_only.load(Relaxed)
    }

    pub(in crate::metadata) fn counts(&self) -> (u64, u64, u64) {
        (
            self.waits.load(Relaxed),
            self.batches.load(Relaxed),
            self.chunks.load(Relaxed),
        )
    }
}

fn is_chunk(resource: &PinResource) -> bool {
    matches!(resource, PinResource::Chunk(_))
}

#[tokio::test(start_paused = true)]
async fn late_chunk_joins_before_durable_admission_and_cancelled_waiter_is_omitted() {
    use super::{DataPin, DataPinLease, MemoryPinStore, PinStore};
    let store = Arc::new(MemoryPinStore::default());
    let window = Window::new(Duration::from_millis(4));
    let pin = window
        .run(DataPinLease::acquire(
            store.clone(),
            DataPin {
                scope: PinScope::Staging,
                catalog: None,
                resources: BTreeSet::new(),
            },
        ))
        .await
        .unwrap();
    let chunk = |i| PinResource::Chunk(crate::ChunkId::new(crate::Digest::hash(&[i])));
    let before = store.inventory().await.unwrap().revision;
    let mut first = Box::pin(pin.try_protect(BTreeSet::from([chunk(1)])));
    assert!(futures::poll!(&mut first).is_pending()); // yield to siblings
    assert!(futures::poll!(&mut first).is_pending()); // waiting at gate
    tokio::time::advance(Duration::from_millis(1)).await;
    let mut cancelled = Box::pin(pin.try_protect(BTreeSet::from([chunk(2)])));
    assert!(futures::poll!(&mut cancelled).is_pending());
    drop(cancelled);
    assert_eq!(store.inventory().await.unwrap().revision, before);
    let (a, b) = tokio::join!(first, pin.try_protect(BTreeSet::from([chunk(3)])));
    assert!(a.unwrap() && b.unwrap());
    assert_eq!(window.counts(), (1, 1, 2));
    let inventory = store.inventory().await.unwrap();
    assert_eq!(inventory.revision, before + 1);
    assert_eq!(
        inventory.pins[pin.token()].resources,
        BTreeSet::from([chunk(1), chunk(3)])
    );
    // A background leader must count admissions even outside the importing task.
    tokio::spawn(async move {
        pin.protect(BTreeSet::from([chunk(4)])).await.unwrap();
    })
    .await
    .unwrap();
    assert_eq!(window.counts(), (2, 2, 3));
    assert_eq!(window.chunk_only_batches(), 2);
    window.record(&BTreeSet::from([
        chunk(5),
        PinResource::StorageObject("pack".into()),
    ]));
    assert_eq!(window.counts(), (2, 3, 4));
    assert_eq!(window.chunk_only_batches(), 2);
    crate::metadata::flush_repository_leases().await.unwrap();
    assert!(store.inventory().await.unwrap().pins.is_empty());
    assert_eq!(
        window.edits(),
        BTreeMap::from([
            ("register".to_string(), 1),
            ("release".to_string(), 1),
            ("chunk".to_string(), 2),
            ("chunk+storage".to_string(), 1),
        ])
    );
}
