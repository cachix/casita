#![cfg(target_os = "linux")]

use std::process::Command;

use wal3::{Error, Setsum, interfaces::checksum_parquet};

#[test]
fn snappy_wal_fits_address_space_limit() {
    const CHILD: &str = "CASITA_TEST_WAL_ADDRESS_SPACE_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "snappy_wal_fits_address_space_limit",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            child.status.success(),
            "bounded WAL test exited with {}\n{}\n{}",
            child.status,
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr),
        );
        return;
    }

    const ADDRESS_SPACE_LIMIT: libc::rlim_t = 256 * 1024 * 1024;
    let limit = libc::rlimit {
        rlim_cur: ADDRESS_SPACE_LIMIT,
        rlim_max: ADDRESS_SPACE_LIMIT,
    };
    // SAFETY: The limit is initialized and only applies to this child process.
    let result = unsafe { libc::setrlimit(libc::RLIMIT_AS, &limit) };
    assert_eq!(result, 0, "{}", std::io::Error::last_os_error());

    let bytes = include_bytes!("../fixtures/valid.parquet");
    let (sum, records, relative, epoch) = checksum_parquet(bytes, true, None).unwrap();
    assert!(!relative);
    assert_eq!(epoch, 12345);
    assert_eq!(records.len(), 4);
    let mut expected_sum = Setsum::default();
    for (row, (position, actual)) in records.into_iter().enumerate() {
        let body: Vec<u8> = (0..128).map(|i| ((i + row * 31) % 251) as u8).collect();
        let offset = 41 + row as u64;
        assert_eq!(position.offset(), offset);
        assert_eq!(actual, body);
        expected_sum.insert_vectored(&[&offset.to_be_bytes(), &epoch.to_be_bytes(), &body]);
    }
    assert_eq!(sum, expected_sum);
    assert!(matches!(
        checksum_parquet(&bytes[..bytes.len() - 8], true, None),
        Err(Error::CorruptFragment(_))
    ));
}
