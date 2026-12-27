// One window per process so the importer has an independent memory high-water mark.
#[tokio::test]
#[ignore = "benchmark run s3-pin-window"]
async fn benchmark_pin_window() {
    use crate::metadata::pins::window::Window;
    let source = std::env::var_os("CASITA_PIN_WINDOW_SOURCE").unwrap();
    let delay_ms: u64 = std::env::var("CASITA_PIN_WINDOW_MS")
        .unwrap()
        .parse()
        .unwrap();
    let grouped = std::env::var("CASITA_PIN_WINDOW_GROUP").as_deref() == Ok("1");
    assert!(!grouped || delay_ms == 0);
    let concurrency = std::env::var("CASITA_PIN_WINDOW_FILES")
        .unwrap()
        .parse()
        .unwrap();
    let _lock = rustfs_test_lock().lock().await;
    let rustfs = Rustfs::start();
    let bucket = rustfs_bucket(&rustfs).await;
    let http = Arc::new(rustfs_http::Probe::default());
    let repo = rustfs_repository(http.client(&bucket), "window", "writer").await;
    let pins = repo.metadata().pin_store().await.unwrap();
    let name = RootName::try_from("bench/current").unwrap();
    let import = crate::import::FilesystemImport::new(source, name.clone())
        .with_file_concurrency(concurrency);
    crate::flush_repository_leases().await.unwrap();
    http.take_pin_counts();
    let window = Window::new(Duration::from_millis(delay_ms));
    let started = Instant::now();
    let ingest = window.run(repo.import(import));
    let (result, readers, eof_waits) = if grouped {
        crate::repository::read_group::run(ingest).await
    } else {
        (ingest.await, 0, 0)
    };
    let root = result.unwrap();
    crate::flush_repository_leases().await.unwrap();
    let (waits, batches, chunks) = window.counts();
    let nanos = started.elapsed().as_nanos();
    let (gets, puts) = http.take_pin_counts();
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
            "grouped":grouped, "small_readers":readers, "eof_waits":eof_waits,
            "waits":waits, "chunk_batches":batches, "chunks":chunks,
            "pin_gets":gets, "pin_puts":puts, "import_nanos":nanos,
            "peak_rss_kib":peak_kib,
        })
    );
}
