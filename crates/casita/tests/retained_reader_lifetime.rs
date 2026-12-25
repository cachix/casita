//! Keep this last-owner check in a process that never spawns children.
//! Between fork and exec a sibling's child can still hold the reader lock
//! after the final local handle has dropped.
#![cfg(all(feature = "native", feature = "experimental"))]

use casita::Repository;
use casita::experimental::{FilePinStore, PinStore};

#[test]
fn retained_pin_releases_after_its_runtime_shuts_down() {
    let directory = tempfile::tempdir().unwrap();
    let ledger = || FilePinStore::new(directory.path().join("casita.sqlite.online-pins"));
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let reader = runtime.block_on(async {
        let repo = Repository::local(directory.path()).await.unwrap();
        let key = repo
            .import(casita::import::BlobImport::new(
                &b"runtime independent ownership"[..],
                "current".parse().unwrap(),
            ))
            .await
            .unwrap();
        repo.flush().await.unwrap();
        let session = repo.retained_reader().await.unwrap();
        session.open(&key).await.unwrap().unwrap()
    });
    drop(runtime);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        assert_eq!(ledger().inventory().await.unwrap().pins.len(), 1);
    });
    drop(runtime);
    drop(reader);
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        assert!(ledger().inventory().await.unwrap().pins.is_empty());
    });
}
