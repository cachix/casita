// One window per process so the importer has an independent memory high-water mark.
#[tokio::test]
#[ignore = "benchmark run s3-pin-window"]
async fn benchmark_pin_window() {
    use crate::metadata::pins::window::Window;
    use crate::repository::pin_batch::{self, Mode};
    let source = std::env::var_os("CASITA_PIN_WINDOW_SOURCE").unwrap();
    let delay_ms: u64 = std::env::var("CASITA_PIN_WINDOW_MS")
        .unwrap()
        .parse()
        .unwrap();
    let grouped = std::env::var("CASITA_PIN_WINDOW_GROUP").as_deref() == Ok("1");
    let opening = std::env::var("CASITA_PIN_WINDOW_OPENING").as_deref() == Ok("1");
    let batch = std::env::var("CASITA_PIN_WINDOW_BATCH").as_deref() == Ok("1");
    let uniform = std::env::var("CASITA_PIN_WINDOW_UNIFORM").as_deref() == Ok("1");
    let bounded = std::env::var("CASITA_PIN_WINDOW_BOUNDED").as_deref() == Ok("1");
    assert!(!bounded || uniform);
    assert!(!uniform || batch);
    assert!(!batch || (!grouped && delay_ms == 0));
    assert!(!opening || grouped);
    assert!(!grouped || delay_ms == 0);
    let concurrency = std::env::var("CASITA_PIN_WINDOW_FILES")
        .unwrap()
        .parse()
        .unwrap();
    let reuse = std::env::var("CASITA_PIN_WINDOW_REUSE").as_deref() == Ok("1");
    assert!(!reuse || (!batch && !grouped && delay_ms == 0));
    let _lock = rustfs_test_lock().lock().await;
    let rustfs = Rustfs::start();
    let bucket = rustfs_bucket(&rustfs).await;
    // Seed through another client, outside the measured interval. A new
    // root name forces publication even when all data is already packed.
    let seeded = if reuse {
        let seed =
            rustfs_repository(Arc::new(bucket.clone().build().unwrap()), "window", "seed").await;
        let request = crate::import::FilesystemImport::new(
            source.clone(),
            RootName::try_from("bench/seed").unwrap(),
        )
        .with_file_concurrency(concurrency);
        let root = seed.import(request).await.unwrap();
        drop(seed);
        crate::flush_repository_leases().await.unwrap();
        Some(root)
    } else {
        None
    };
    let http = Arc::new(rustfs_http::Probe::default());
    let window = Window::new(Duration::from_millis(delay_ms));
    let repo = window
        .run(rustfs_repository(http.client(&bucket), "window", "writer"))
        .await;
    let pins = repo.metadata().pin_store().await.unwrap();
    let name = RootName::try_from("bench/current").unwrap();
    let import = crate::import::FilesystemImport::new(source, name.clone())
        .with_file_concurrency(concurrency)
        .reread(reuse);
    crate::flush_repository_leases().await.unwrap();
    http.take_pin_counts();
    window.take_edits();
    http.pack_puts.store(0, Ordering::Relaxed);
    let slow_ms = std::env::var("CASITA_PIN_WINDOW_SLOW_MS")
        .ok()
        .map(|value| value.parse::<u64>().unwrap());
    let started = Instant::now();
    let ingest = crate::repository::slow_reader::run(
        slow_ms,
        concurrency.get(),
        window.run(repo.import(import)),
    );
    let ((result, slow), readers, eof_waits, queue) = if batch {
        let mode = if bounded { Mode::Bounded } else if uniform { Mode::Uniform } else { Mode::Batch };
        let (result, counts) = pin_batch::run(mode, ingest).await;
        (result, counts.queued, 0, counts)
    } else if grouped {
        let (result, readers, waits) = crate::repository::read_group::run(opening, ingest).await;
        (result, readers, waits, Default::default())
    } else {
        (ingest.await, 0, 0, Default::default())
    };
    let root = result.unwrap();
    crate::flush_repository_leases().await.unwrap();
    let (waits, batches, chunks) = window.counts();
    let nanos = started.elapsed().as_nanos();
    let (gets, puts) = http.take_pin_counts();
    let ledger_edits = window.take_edits();
    let pack_puts = http.pack_puts.load(Ordering::Relaxed);
    if let Some(seeded) = seeded {
        assert_eq!(seeded, root);
        assert_eq!(pack_puts, 0);
    } else {
        assert!(pack_puts > 0);
    }
    let peak_kib = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|text| {
            text.lines().find_map(|line| {
                line.strip_prefix("VmHWM:")?
                    .split_whitespace()
                    .next()?
                    .parse::<u64>()
                    .ok()
            })
        });
    assert!(pins.inventory().await.unwrap().pins.is_empty());
    drop(repo);
    let reader = rustfs_repository(Arc::new(bucket.build().unwrap()), "window", "reader").await;
    assert_eq!(
        reader
            .metadata()
            .snapshot()
            .await
            .unwrap()
            .root(&name)
            .await
            .unwrap(),
        Some(root.clone())
    );
    assert!(matches!(
        reader.verify_closure(&root).await.unwrap(),
        crate::ClosureStatus::Complete { .. }
    ));
    drop(reader);
    crate::flush_repository_leases().await.unwrap();
    assert!(pins.inventory().await.unwrap().pins.is_empty());
    println!(
        "pin_window {}",
        serde_json::json!({
            "root":root.to_string(), "window_ms":delay_ms, "file_concurrency":concurrency.get(),
            "opening":opening, "ledger_edits":ledger_edits,
            "grouped":grouped, "small_readers":readers,
            "eof_waits":eof_waits, "batch":batch, "uniform":uniform,
            "queue_waits":queue.waits, "queue_timeouts":queue.timeouts,
            "queue_bypasses":queue.bypasses, "queue_bound_ms":if bounded { pin_batch::BOUND_MS } else { 0 },
            "reuse":reuse, "pack_puts":pack_puts, "chunk_only_batches":window.chunk_only_batches(),
            "waits":waits, "chunk_batches":batches, "chunks":chunks,
            "pin_gets":gets, "pin_puts":puts, "import_nanos":nanos,
            "peak_rss_kib":peak_kib, "slow":slow,
        })
    );
}
