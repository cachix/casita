//! Counts the production optimistic edit path and wire codec, without network.
use super::*;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
struct Counts {
    gets: AtomicU64,
    puts: AtomicU64,
    read_bytes: AtomicU64,
    write_bytes: AtomicU64,
}

#[derive(Default)]
struct Counted {
    queue: EditQueue<u64>,
    versioned: bool,
    state: tokio::sync::Mutex<PinInventory>,
    counts: Counts,
}

#[async_trait]
impl Backend for Counted {
    type Version = u64;

    async fn edit(&self, operation: Operation) -> Result<Outcome, MetadataError> {
        optimistic_edit(self, Some(&self.queue), operation).await
    }

    async fn load(&self) -> Result<(PinInventory, u64), MetadataError> {
        let state = self.state.lock().await;
        let bytes = codec::encode(&state)?;
        self.counts.gets.fetch_add(1, Ordering::Relaxed);
        self.counts
            .read_bytes
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        Ok((codec::decode(&bytes)?, state.revision))
    }

    async fn compare_exchange(
        &self,
        expected: u64,
        state: PinInventory,
    ) -> Result<Exchange<u64>, MetadataError> {
        let bytes = codec::encode(&state)?;
        self.counts.puts.fetch_add(1, Ordering::Relaxed);
        self.counts
            .write_bytes
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        let mut current = self.state.lock().await;
        if current.revision != expected {
            return Ok(Exchange::Conflict);
        }
        *current = codec::decode(&bytes)?;
        Ok(Exchange::Committed(
            self.versioned.then_some((state, current.revision)),
        ))
    }
}

#[tokio::test]
#[ignore = "permanent remote pin request/codec benchmark"]
async fn benchmark_remote_pin_cost() {
    // These are active pins in one process, deliberately not advertised as
    // independent processes or a latency/throughput comparison.
    for writers in [1, 10, 32, 64, 100] {
        for resources in [7, 8, 9, 64] {
            for batch in [1, 8] {
                let store = Counted {
                    versioned: true,
                    ..Default::default()
                };
                let mut tokens = Vec::new();
                for _ in 0..writers {
                    tokens.push(
                        store
                            .register(DataPin {
                                scope: PinScope::Staging,
                                catalog: None,
                                resources: BTreeSet::new(),
                            })
                            .await
                            .unwrap()
                            .unwrap(),
                    );
                }
                for offset in (0..resources).step_by(batch) {
                    for (owner, token) in tokens.iter().enumerate() {
                        let additions = (offset..(offset + batch).min(resources))
                            .map(|index| {
                                PinResource::StorageObject(format!("objects/{owner:04}/{index:08}"))
                            })
                            .collect();
                        assert!(store.protect(token, additions).await.unwrap());
                    }
                }
                let inventory = store.state.lock().await.clone();
                assert_eq!(inventory.pins.len(), writers);
                for pin in inventory.pins.values() {
                    assert_eq!(pin.resources.len(), resources);
                }
                for token in tokens {
                    store.release(&token).await.unwrap();
                }
                assert!(store.state.lock().await.pins.is_empty());
                let expected = (writers * (2 + resources.div_ceil(batch))) as u64;
                let gets = store.counts.gets.load(Ordering::Relaxed);
                assert_eq!(gets, 1);
                assert_eq!(store.counts.puts.load(Ordering::Relaxed), expected);
                println!(
                    "remote_pin_cost_sample {}",
                    serde_json::json!({
                        "writers": writers, "resources": resources, "batch": batch,
                        "gets": gets, "puts": expected,
                        "read_bytes": store.counts.read_bytes.load(Ordering::Relaxed),
                        "write_bytes": store.counts.write_bytes.load(Ordering::Relaxed),
                        "correctness": "production codec roundtrip; complete inventory; release",
                    })
                );
            }
        }
    }
}

#[tokio::test]
async fn only_confirmed_versions_can_save_a_get() {
    for versioned in [false, true] {
        let store = Counted {
            versioned,
            ..Default::default()
        };
        let token = store
            .register(DataPin {
                scope: PinScope::Staging,
                catalog: None,
                resources: BTreeSet::new(),
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(store.counts.gets.load(Ordering::Relaxed), 1);
        store.release(&token).await.unwrap();
        assert_eq!(
            store.counts.gets.load(Ordering::Relaxed),
            if versioned { 1 } else { 2 }
        );
        assert_eq!(store.counts.puts.load(Ordering::Relaxed), 2);
        assert!(store.inventory().await.unwrap().pins.is_empty());
        assert_eq!(
            store.counts.gets.load(Ordering::Relaxed),
            if versioned { 2 } else { 3 }
        );
    }
}
