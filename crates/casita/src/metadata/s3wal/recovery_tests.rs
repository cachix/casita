// Included in s3wal::tests to share the RustFS bucket and repository fixtures.
mod recovery {
    use super::*;
    use crate::import::BlobImport;

    #[tokio::test]
    async fn recovered_append_preserves_a_later_root_replacement() {
        run(&[(0, true)]).await;
    }

    #[tokio::test]
    #[ignore = "benchmark run s3wal-recovered-append"]
    async fn benchmark_recovered_append() {
        run(&[
            (0, false),
            (0, true),
            (MAX_TAIL_DELTAS - 1, true),
            (MAX_TAIL_DELTAS, true),
        ])
        .await;
    }

    async fn run(cases: &[(usize, bool)]) {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let bucket = rustfs_bucket(&rustfs).await;
        for &(prior, replace) in cases {
            let phase = format!("recovered_{prior}_{}", usize::from(replace));
            let race = Arc::new(rustfs_http::Probe::default());
            let client = || race.client(&bucket);
            let first = rustfs_repository(client(), &phase, "first").await;
            let root: RootName = "race".parse().unwrap();
            let mut revision = first.metadata().opened_snapshot().revision();
            for _ in 0..prior {
                revision = first
                    .metadata()
                    .commit(&revision, MetadataMutation::new())
                    .await
                    .unwrap()
                    .revision;
            }
            let generation = first
                .metadata()
                .snapshot()
                .await
                .unwrap()
                .generation()
                .unwrap();
            race.puts.lock().unwrap().clear();
            race.pause.store(true, Ordering::SeqCst);

            let publish = first.import(BlobImport::new(&b"first"[..], root.clone()));
            let recover = async {
                tokio::time::timeout(Duration::from_secs(30), race.reached.notified())
                    .await
                    .expect("first writer did not reach manifest publication");
                let peer = rustfs_repository(client(), &phase, "peer").await;
                let recovered = peer.metadata().opened_snapshot();
                assert_eq!(recovered.generation().unwrap(), generation + 1);
                let original = recovered.root(&root).await.unwrap().unwrap();
                let expected = if replace {
                    let key = peer
                        .import(BlobImport::new(&b"replacement"[..], root.clone()))
                        .await
                        .unwrap();
                    assert_ne!(key, original);
                    key
                } else {
                    original.clone()
                };
                race.resume.notify_one();
                (original, expected)
            };
            let (published, (original, expected)) = tokio::join!(publish, recover);
            assert_eq!(published.unwrap(), original);
            drop(first);
            crate::flush_repository_leases().await.unwrap();

            let reader = rustfs_repository(client(), &phase, "reader").await;
            let current = reader.metadata().opened_snapshot();
            let advanced = current.generation().unwrap() - generation;
            assert_eq!(
                current.root(&root).await.unwrap(),
                Some(expected),
                "{phase}"
            );
            assert_eq!(advanced, 1 + u64::from(replace), "{phase}");
            drop(current);
            drop(reader);
            crate::flush_repository_leases().await.unwrap();

            let puts = race.puts.lock().unwrap();
            let count = |kind, status| {
                puts.iter()
                    .filter(|&&entry| entry == (kind, status))
                    .count()
            };
            let fragments = count("fragment", 200);
            let manifests = count("manifest", 200);
            let conflicts = count("manifest", 412);
            assert_eq!(fragments as u64, advanced, "{phase}: {puts:?}");
            assert_eq!(manifests, fragments, "{phase}: {puts:?}");
            assert_eq!(conflicts, 1, "{phase}: {puts:?}");
            assert_eq!(
                puts.len(),
                fragments + manifests + conflicts,
                "{phase}: {puts:?}"
            );
            println!(
                "{phase}_generations {advanced} {phase}_fragments {fragments} {phase}_manifests {manifests} {phase}_conflicts {conflicts}"
            );
        }
    }
}
