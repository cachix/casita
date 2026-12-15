//! One-member replacements, unchanged publication and reuse of a stable group.
use casita::experimental::{
    BlobGc, ClosureStatus, LinkedObject, MetadataStore, ObjectKey, Repository, RootName,
    flush_repository_leases,
};
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

const ROTATION: usize = 32;

struct Fixture<PS, SS> {
    repo: Repository<PS, SS>,
    name: RootName,
    keep: BTreeSet<ObjectKey>,
    choices: Vec<ObjectKey>,
    index: usize,
}

impl<PS: BlobGc + 'static, SS: MetadataStore + 'static> Fixture<PS, SS> {
    async fn new(repo: Repository<PS, SS>, width: usize, grouped: bool) -> Self {
        // Keep the entire input pool alive independently of the measured root.
        let session = repo.mutation_session().await.unwrap();
        let mut keys = Vec::new();
        let mut batch = Vec::new();
        for i in 0..width + ROTATION {
            let item = session.stage_blob(&(i as u64).to_le_bytes()).await.unwrap();
            keys.push(item.record().key().clone());
            batch.push(item);
            if batch.len() == repo.limits().max_batch_objects {
                session
                    .publish_unrooted(std::mem::take(&mut batch))
                    .await
                    .unwrap();
            }
        }
        let pool = session
            .stage_linked(&keys.iter().cloned().collect(), &[])
            .await
            .unwrap();
        let key = pool.record().key().clone();
        batch.push(pool);
        session
            .publish_rooted(batch, "pool".parse().unwrap(), key)
            .await
            .unwrap();
        let name: RootName = "selection".parse().unwrap();
        let mut keep: BTreeSet<ObjectKey> = keys[..width - 1].iter().cloned().collect();
        if grouped {
            // Only the last slot ever changes. Publish the stable members once.
            let stable = session.stage_linked(&keep, &[]).await.unwrap();
            let key = stable.record().key().clone();
            assert!(stable.record().links().iter().eq(&keep));
            session.publish_unrooted(vec![stable]).await.unwrap();
            keep = BTreeSet::from([key]);
        }
        keep.insert(keys[width - 1].clone());
        let selection = session.stage_linked(&keep, &[]).await.unwrap();
        let initial = selection.record().key().clone();
        session
            .publish_rooted(vec![selection], name.clone(), initial.clone())
            .await
            .unwrap();
        drop(session);
        assert_eq!(
            repo.verify_closure(&initial).await.unwrap(),
            ClosureStatus::Complete {
                objects: width + 1 + usize::from(grouped)
            }
        );
        flush_repository_leases().await.unwrap();
        Self {
            repo,
            name,
            keep,
            choices: keys.split_off(width - 1),
            index: 0,
        }
    }

    async fn measure(&mut self, iterations: u64, mode: &str) -> Duration {
        let mut elapsed = Duration::ZERO;
        for _ in 0..iterations {
            if mode != "unchanged" {
                assert!(
                    self.keep
                        .remove(&self.choices[self.index % self.choices.len()])
                );
                self.index += 1;
                assert!(
                    self.keep
                        .insert(self.choices[self.index % self.choices.len()].clone())
                );
            }
            // Both paths start with canonical keys. Exclude input mutation, the
            // reference encoding, snapshot checks and GC from the timer.
            let links: Vec<_> = self.keep.iter().cloned().collect();
            let bytes = LinkedObject::encode(&links, &[]).unwrap();
            let expected = LinkedObject::key(&bytes).unwrap();
            let before = self.repo.metadata().snapshot().await.unwrap();
            assert_eq!(
                before.object(&expected).await.unwrap().is_some(),
                mode == "unchanged"
            );
            drop(before);

            let start = Instant::now();
            let session = self.repo.mutation_session().await.unwrap();
            let staged = if mode == "manual" {
                let payload = LinkedObject::encode(&links, &[]).unwrap();
                let key = LinkedObject::key(&payload).unwrap();
                session.stage_object(key, &payload).await.unwrap()
            } else {
                session.stage_linked(&self.keep, &[]).await.unwrap()
            };
            let actual = staged.record().key().clone();
            session
                .publish_rooted(vec![staged], self.name.clone(), actual.clone())
                .await
                .unwrap();
            drop(session);
            elapsed += start.elapsed();

            flush_repository_leases().await.unwrap();
            let snapshot = self.repo.metadata().snapshot().await.unwrap();
            assert_eq!(actual, expected);
            assert_eq!(
                snapshot.root(&self.name).await.unwrap().as_ref(),
                Some(&expected)
            );
            let record = snapshot.object(&expected).await.unwrap().unwrap();
            assert_eq!(record.links(), links);
            assert_eq!(record.payload_size(), bytes.len() as u64);
            drop(snapshot);
            // Rotate through 33 choices, collecting every 32 changes. The next
            // manifest must be absent even when Criterion starts another sample.
            if mode != "unchanged" && self.index.is_multiple_of(ROTATION) {
                self.repo.collect().await.unwrap();
            }
        }
        elapsed
    }
}

fn retention_set(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut group = c.benchmark_group("retention_set");
    group
        .sample_size(10)
        .warm_up_time(Duration::from_millis(200))
        .measurement_time(Duration::from_secs(1));
    // 256-key closure batches, then the 64 and 128 KiB boundaries for
    // manifests of raw blob keys (33 bytes of framing plus 70 per key).
    for width in [1, 32, 255, 256, 257, 935, 936, 1024, 1871, 1872, 4096] {
        for mode in ["manual", "replace", "unchanged", "grouped"] {
            let grouped = mode == "grouped";
            if grouped && !matches!(width, 32 | 256 | 1024 | 4096) {
                continue;
            }
            let mut memory = None;
            group.bench_function(BenchmarkId::new(format!("memory-{mode}"), width), |b| {
                let fixture = memory.get_or_insert_with(|| {
                    rt.block_on(Fixture::new(Repository::memory().unwrap(), width, grouped))
                });
                b.iter_custom(|n| rt.block_on(fixture.measure(n, mode)));
            });

            let mut local = None;
            group.bench_function(BenchmarkId::new(format!("local-{mode}"), width), |b| {
                let (fixture, _dir) = local.get_or_insert_with(|| {
                    rt.block_on(async {
                        let dir = tempfile::tempdir().unwrap();
                        let repo = Repository::local(dir.path()).await.unwrap();
                        (Fixture::new(repo, width, grouped).await, dir)
                    })
                });
                b.iter_custom(|n| rt.block_on(fixture.measure(n, mode)));
            });
        }
    }
}
criterion_group!(benches, retention_set);
criterion_main!(benches);
