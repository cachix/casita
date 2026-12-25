//! Repeated collections on one already-open handle for `benchmark run collection-reuse`.
//! The Python driver owns the temporary fixture and verifies both checkouts.

use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Instant,
};

use casita::experimental::{MetadataStore, Repository, RootName, SpillLimits};
use serde_json::json;
use tracing::field::{Field, Visit};
use tracing_subscriber::{Layer, Registry, layer::Context, prelude::*};

// Aggregate in memory. Formatting or emitting a log line for every database
// call would distort the very intervals we are trying to measure.
#[derive(Default)]
struct SpillTimes {
    opens: u64,
    open_ns: u64,
    read_ns: u64,
    write_ns: u64,
}

impl Visit for SpillTimes {
    fn record_u64(&mut self, field: &Field, value: u64) {
        match field.name() {
            "open_ns" => {
                self.opens += 1;
                self.open_ns += value;
            }
            "read_ns" => self.read_ns += value,
            "write_ns" => self.write_ns += value,
            _ => unreachable!(),
        }
    }

    fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}
}

#[derive(Clone, Default)]
struct SpillLayer(Arc<Mutex<SpillTimes>>);

impl Layer<Registry> for SpillLayer {
    fn enabled(&self, metadata: &tracing::Metadata<'_>, _: Context<'_, Registry>) -> bool {
        metadata.target() == "casita::spill_timing"
    }

    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, Registry>) {
        event.record(&mut *self.0.lock().unwrap());
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut args = std::env::args_os().skip(1);
    let work = PathBuf::from(args.next().expect("fixture directory"));
    let mode = args.next().expect("seed, collect, profile or audit");
    let path = work.join("repository");
    if mode == "seed" {
        std::fs::create_dir(&path).unwrap();
    }
    let repository = Repository::local(&path).await.unwrap();
    let name: RootName = "bench/retained".parse().unwrap();
    if mode == "seed" {
        repository
            .import(casita::import::FilesystemImport::new(
                work.join("retained"),
                name.clone(),
            ))
            .await
            .unwrap();
        repository.flush().await.unwrap();
    }
    let snapshot = repository.metadata().snapshot().await.unwrap();
    let revision = snapshot.revision();
    let target = snapshot.root(&name).await.unwrap().unwrap();
    drop(snapshot);

    if mode == "collect" || mode == "profile" {
        let timings = (mode == "profile").then(|| {
            let layer = SpillLayer::default();
            tracing_subscriber::registry().with(layer.clone()).init();
            layer
        });
        let memory: usize = args.next().unwrap().to_str().unwrap().parse().unwrap();
        let iterations: usize = args.next().unwrap().to_str().unwrap().parse().unwrap();
        assert!(memory > 0 && iterations > 0 && args.next().is_none());
        let repository = repository.with_spill_limits(SpillLimits {
            max_memory_objects: memory,
            max_spill_bytes: 512 * 1024 * 1024,
        });
        let mut passes = Vec::with_capacity(iterations + 1);
        // Keep the first pass separate. No reopening, snapshot queries or
        // lease drains between successive calls on this handle.
        for _ in 0..=iterations {
            let start = Instant::now();
            let outcome = repository.collect().await.unwrap();
            let nanos = start.elapsed().as_nanos();
            assert_eq!(outcome.removed, Default::default());
            assert!(outcome.revision.is_none());
            let mut pass = json!({
                "nanos": nanos,
                "spill_files_opened": outcome.spill.files_opened,
                "spill_peak_bytes": outcome.spill.peak_bytes,
            });
            if let Some(layer) = &timings {
                let times = std::mem::take(&mut *layer.0.lock().unwrap());
                assert_eq!(times.opens, outcome.spill.files_opened);
                pass["spill_ns"] = json!({
                    "open": times.open_ns, "read": times.read_ns, "write": times.write_ns,
                });
            }
            passes.push(pass);
        }
        repository.flush().await.unwrap();
        let snapshot = repository.metadata().snapshot().await.unwrap();
        assert_eq!(snapshot.revision(), revision);
        assert_eq!(snapshot.root(&name).await.unwrap().as_ref(), Some(&target));
        println!(
            "{}",
            json!({
                "root": target.to_string(), "revision": revision.to_string(),
                "memory_objects": memory, "passes": passes,
            })
        );
    } else {
        assert!((mode == "seed" || mode == "audit") && args.next().is_none());
        let report = repository.fsck().await.unwrap();
        assert!(report.is_clean());
        assert_eq!(report.revision, revision);
        repository
            .checkout(&target, work.join(&mode))
            .await
            .unwrap();
        repository.flush().await.unwrap();
        println!(
            "{}",
            json!({
                "root": target.to_string(), "revision": revision.to_string(),
                "roots": report.roots_checked, "objects": report.objects_checked,
                "payloads": report.payloads_checked,
            })
        );
    }
}
