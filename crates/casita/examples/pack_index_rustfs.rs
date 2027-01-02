//! Benchmark helper for `benchmark run s3-pack-index`.
//!
//! It creates a fresh RustFS bucket, imports one tree through the real S3/s3wal
//! profile, deletes the advisory pointer, then proves cold and warm reopens
//! recover the catalog directly from s3wal state.

#[cfg(feature = "s3")]
#[path = "../benches/bench_util/io_counter.rs"]
#[allow(dead_code)]
mod io_counter;

#[cfg(feature = "s3")]
#[path = "pack_index_rustfs/requests.rs"]
mod requests;

#[cfg(not(feature = "s3"))]
fn main() {
    eprintln!("pack_index_rustfs requires --features s3");
    std::process::exit(2);
}

#[cfg(feature = "s3")]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use std::sync::Arc;
    use std::time::Instant;

    use casita::experimental::object_store::aws::AmazonS3Builder;
    use casita::experimental::object_store::path::Path;
    use casita::experimental::object_store::{ObjectStore, ObjectStoreExt};
    use casita::experimental::{
        ChunkedBlobStore, MetadataMutation, MetadataStore, Repository, RootName,
        S3WalMetadataStore, S3WalReadStats,
    };
    use futures::TryStreamExt;

    type S3Repository = Repository<ChunkedBlobStore, S3WalMetadataStore>;

    fn print_wal_stats(prefix: &str, stats: S3WalReadStats) {
        println!(
            "{prefix}-wal-writer-open-requests {}",
            stats.writer_open_requests
        );
        println!("{prefix}-wal-writer-open-nanos {}", stats.writer_open_nanos);
        println!(
            "{prefix}-wal-manifest-load-requests {}",
            stats.manifest_load_requests
        );
        println!(
            "{prefix}-wal-manifest-load-nanos {}",
            stats.manifest_load_nanos
        );
        println!(
            "{prefix}-wal-manifest-refresh-requests {}",
            stats.manifest_refresh_requests
        );
        println!(
            "{prefix}-wal-manifest-refresh-nanos {}",
            stats.manifest_refresh_nanos
        );
        println!(
            "{prefix}-wal-fragment-get-requests {}",
            stats.fragment_get_requests
        );
        println!(
            "{prefix}-wal-fragment-get-bytes {}",
            stats.fragment_get_bytes
        );
        println!("{prefix}-wal-fragment-records {}", stats.fragment_records);
        println!(
            "{prefix}-wal-fragment-record-bytes {}",
            stats.fragment_record_bytes
        );
        println!(
            "{prefix}-wal-fragment-get-nanos {}",
            stats.fragment_get_nanos
        );
        println!(
            "{prefix}-wal-fragment-parse-nanos {}",
            stats.fragment_parse_nanos
        );
        println!(
            "{prefix}-wal-state-decode-nanos {}",
            stats.state_decode_nanos
        );
        println!(
            "{prefix}-wal-fragment-put-requests {}",
            stats.fragment_put_requests
        );
        println!(
            "{prefix}-wal-manifest-put-requests {}",
            stats.manifest_put_requests
        );
        println!("{prefix}-wal-cache-hits {}", stats.checkpoint_cache_hits);
        println!(
            "{prefix}-wal-cache-misses {}",
            stats.checkpoint_cache_misses
        );
        println!("{prefix}-wal-checkpoint-bytes {}", stats.checkpoint_bytes);
        println!(
            "{prefix}-wal-checkpoint-objects {}",
            stats.checkpoint_objects
        );
        println!("{prefix}-wal-checkpoint-roots {}", stats.checkpoint_roots);
        println!(
            "{prefix}-wal-checkpoint-validated {}",
            stats.checkpoint_validated
        );
        println!("{prefix}-wal-tail-deltas {}", stats.tail_deltas);
        println!(
            "{prefix}-wal-logical-shard-get-requests {}",
            stats.logical_shard_get_requests
        );
        println!(
            "{prefix}-wal-logical-shard-put-requests {}",
            stats.logical_shard_put_requests
        );
        println!(
            "{prefix}-wal-logical-shard-barrier-get-requests {}",
            stats.logical_shard_barrier_get_requests
        );
        println!(
            "{prefix}-wal-logical-shard-barrier-put-requests {}",
            stats.logical_shard_barrier_put_requests
        );
        println!(
            "{prefix}-wal-logical-shard-inventory-list-requests {}",
            stats.logical_shard_inventory_list_requests
        );
        println!(
            "{prefix}-wal-logical-shard-delete-requests {}",
            stats.logical_shard_delete_requests
        );
    }

    async fn open_repository(
        builder: &AmazonS3Builder,
        prefix: &str,
        writer: &str,
        target: u64,
        counts: Option<Arc<io_counter::Counts>>,
    ) -> Result<(S3Repository, S3WalReadStats, u64, u64), Box<dyn std::error::Error + Send + Sync>>
    {
        let objects = builder.clone().build()?;
        let objects: Arc<dyn ObjectStore> = match counts {
            Some(counts) => Arc::new(io_counter::Counted {
                inner: Arc::new(objects),
                counts,
            }),
            None => Arc::new(objects),
        };
        let started = Instant::now();
        let state = S3WalMetadataStore::open(objects, format!("{prefix}/state"), writer)
            .await
            .map_err(std::io::Error::other)?;
        let state_elapsed = started.elapsed();
        // Keep the WAL recovery budget independent of bootstrap admission.
        let recovery = state.read_stats();
        let started = Instant::now();
        let repository = Repository::from_s3wal(
            state,
            casita::experimental::PackOptions {
                target_size: target,
                cache_capacity: 0,
            },
        )
        .await?;
        let payload_elapsed = started.elapsed();
        Ok((
            repository,
            recovery,
            u64::try_from(payload_elapsed.as_nanos()).unwrap_or(u64::MAX),
            u64::try_from(state_elapsed.as_nanos()).unwrap_or(u64::MAX),
        ))
    }

    let mut args = std::env::args_os().skip(1);
    let source = args.next().ok_or("missing source tree")?;
    let target: u64 = args
        .next()
        .ok_or("missing pack target")?
        .to_str()
        .ok_or("pack target is not UTF-8")?
        .parse()?;
    let writer = args
        .next()
        .ok_or("missing writer")?
        .to_str()
        .ok_or("writer is not UTF-8")?
        .to_owned();
    let endpoint = args
        .next()
        .ok_or("missing RustFS endpoint")?
        .to_str()
        .ok_or("RustFS endpoint is not UTF-8")?
        .to_owned();
    let mut import =
        casita::import::FilesystemImport::new(source, RootName::try_from("bench/current")?);
    if let Some(limit) = args.next() {
        import = import.with_file_concurrency(
            limit
                .to_str()
                .ok_or("file concurrency is not UTF-8")?
                .parse()?,
        );
    }
    if args.next().is_some() {
        return Err("unexpected trailing argument".into());
    }

    let bucket = format!("test-{writer}");
    let credentials = aws_sdk_s3::config::Credentials::new(
        "minio",
        "minio123",
        None,
        None,
        "casita-rustfs-benchmark",
    );
    let client_config = aws_sdk_s3::config::Builder::new()
        .endpoint_url(&endpoint)
        .credentials_provider(credentials)
        .behavior_version_latest()
        .region(aws_sdk_s3::config::Region::new("us-east-1"))
        // The only SDK call is bucket setup. One successful attempt.
        .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
        .force_path_style(true)
        .build();
    aws_sdk_s3::Client::from_conf(client_config)
        .create_bucket()
        .bucket(&bucket)
        .send()
        .await?;
    let requests = requests::Requests::default();
    requests.phase("seed-open");
    let builder = AmazonS3Builder::new()
        .with_bucket_name(&bucket)
        .with_access_key_id("minio")
        .with_secret_access_key("minio123")
        .with_region("us-east-1")
        .with_endpoint(&endpoint)
        .with_allow_http(true)
        .with_checksum_algorithm(casita::experimental::object_store::aws::Checksum::SHA256)
        .with_http_connector(requests.clone());
    let prefix = format!("pack-index/{writer}");

    let counts = Arc::new(io_counter::Counts::default());
    let (repository, _, _, _) = open_repository(
        &builder,
        &prefix,
        &format!("{writer}-seed"),
        target,
        Some(counts.clone()),
    )
    .await?;
    // Bound the interval with drains so asynchronous releases are counted
    // with the operation that created their pins.
    casita::experimental::flush_repository_leases().await?;
    counts.reset();
    requests.phase("import");
    let started = Instant::now();
    let root = repository.import(import).await?;
    casita::experimental::flush_repository_leases().await?;
    println!("import-wall-nanos {}", started.elapsed().as_nanos());
    println!("import-root {root}");
    println!(
        "import-pin-put-bytes {}",
        counts
            .pin_put_bytes
            .load(std::sync::atomic::Ordering::Relaxed)
    );
    println!(
        "import-pin-gets {}",
        counts.pin_gets.load(std::sync::atomic::Ordering::Relaxed)
    );
    println!(
        "import-pin-puts {}",
        counts.pin_puts.load(std::sync::atomic::Ordering::Relaxed)
    );
    requests.phase("checkpoint");
    // Put the measured reopen at exactly one delta after a full checkpoint,
    // regardless of how many bounded import commits the corpus required.
    let mut revision = repository.metadata().snapshot().await?.revision();
    while repository.metadata().read_stats().tail_deltas != 0 {
        revision = repository
            .metadata()
            .commit(&revision, MetadataMutation::new())
            .await?
            .revision;
    }
    repository
        .metadata()
        .commit(&revision, MetadataMutation::new())
        .await?;
    drop(repository);

    casita::experimental::flush_repository_leases().await?;
    requests.phase("maintenance");
    let maintenance = builder.clone().build()?;
    let pack_prefix = Path::from(format!("{prefix}/payloads/packs"));
    let pack_count = maintenance
        .list(Some(&pack_prefix))
        .try_collect::<Vec<_>>()
        .await?
        .len();
    if pack_count == 0 {
        return Err("import produced no packs".into());
    }
    maintenance
        .delete(&Path::from(format!("{prefix}/payloads/pack-index-current")))
        .await?;

    println!("pack-count {pack_count}");
    for (label, open_phase, verify_phase) in [
        ("cold", "cold-open", "cold-verify"),
        ("warm", "warm-open", "warm-verify"),
    ] {
        requests.phase(open_phase);
        let started = Instant::now();
        let (repo, open_wal_stats, payload_nanos, state_nanos) = open_repository(
            &builder,
            &prefix,
            &format!("{writer}-{label}"),
            target,
            None,
        )
        .await?;
        let elapsed = started.elapsed();
        repo.metadata().reset_read_stats();
        let snapshot_started = Instant::now();
        let _ = repo.metadata().snapshot().await?;
        let first_snapshot_elapsed = snapshot_started.elapsed();
        let command_elapsed = started.elapsed();
        let first_snapshot_wal_stats = repo.metadata().read_stats();
        repo.metadata().reset_read_stats();
        let snapshot_started = Instant::now();
        let _ = repo.metadata().snapshot().await?;
        let repeat_snapshot_elapsed = snapshot_started.elapsed();
        let repeat_snapshot_wal_stats = repo.metadata().read_stats();
        let stats = repo
            .payloads()
            .pack_read_stats()
            .ok_or("S3 store did not expose pack statistics")?;
        casita::experimental::flush_repository_leases().await?;
        requests.phase(verify_phase);
        if !matches!(
            repo.verify_closure(&root).await?,
            casita::experimental::ClosureStatus::Complete { .. }
        ) {
            return Err(format!("{label}-opened S3 closure is incomplete").into());
        }
        drop(repo);
        casita::experimental::flush_repository_leases().await?;

        println!("{label}-wall-nanos {}", elapsed.as_nanos());
        println!("{label}-command-nanos {}", command_elapsed.as_nanos());
        println!(
            "{label}-first-snapshot-nanos {}",
            first_snapshot_elapsed.as_nanos()
        );
        println!(
            "{label}-repeat-snapshot-nanos {}",
            repeat_snapshot_elapsed.as_nanos()
        );
        println!("{label}-payload-open-nanos {payload_nanos}");
        println!("{label}-state-open-nanos {state_nanos}");
        println!("{label}-list-requests {}", stats.list_requests);
        println!(
            "{label}-footer-range-requests {}",
            stats.footer_range_requests
        );
        println!("{label}-footer-range-bytes {}", stats.footer_range_bytes);
        println!(
            "{label}-index-pointer-requests {}",
            stats.index_pointer_requests
        );
        println!("{label}-index-requests {}", stats.index_requests);
        println!("{label}-index-bytes {}", stats.index_bytes);
        println!("{label}-index-hash-nanos {}", stats.index_hash_nanos);
        println!("{label}-index-decode-nanos {}", stats.index_decode_nanos);
        println!("{label}-index-hits {}", stats.index_hits);
        println!("{label}-index-fallbacks {}", stats.index_fallbacks);
        println!("{label}-index-put-requests {}", stats.index_put_requests);
        println!("{label}-index-put-bytes {}", stats.index_put_bytes);
        println!(
            "{label}-index-sharded-base {}",
            u8::from(stats.index_sharded_base)
        );
        println!(
            "{label}-index-checkpoint-base {}",
            u8::from(stats.index_checkpoint_base)
        );
        println!("{label}-index-run-objects {}", stats.index_run_objects);
        print_wal_stats(open_phase, open_wal_stats);
        print_wal_stats(&format!("{label}-first-snapshot"), first_snapshot_wal_stats);
        print_wal_stats(
            &format!("{label}-repeat-snapshot"),
            repeat_snapshot_wal_stats,
        );
    }
    requests.report();
    Ok(())
}
