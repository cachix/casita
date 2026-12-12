# WAL dependency sources

Casita selects `wal3/` directly, and WAL3 selects `parquet/` directly. This source selection also works for applications that depend on Casita from Git. Both copies are excluded from Casita's workspace.

- `parquet/` comes from the crates.io Parquet 60.2.0 archive, SHA-256 `6701f0dd63f5ee23a0f1f2865ff76825c301759d6ab649e3e5686cc32d066957`. The Apache license and NOTICE are included. The local decoder changes in `src/compression.rs` and `src/file/serialized_reader.rs` carry forward the page allocation guard from Casita PR #82. The compact Thrift reader is from the published archive. Trailing whitespace was removed from two upstream files, and the archive lockfile is omitted.
- `wal3/` comes from the WAL3 mirror in Casita PR #82. Its production source matches Chroma commit `0c870b88a3b93dd67e60acf49c7e49ba2016de3c` apart from whitespace. The standalone manifest selects Arrow and Parquet 60.2.0 and pins its sibling Chroma crates to the same Git commit as Casita. The Chroma Apache-2.0 license is included.

The root `cargo deny` check covers the resolved graph. For future updates, also audit the registry release matching the vendored Parquet version and review the local patch. Path dependency advisories may not match the registry source identity.

Run `cargo test -p casita --all-features --test wal_allocation --test wal_legacy_codecs` to check the current fragment under a Linux address-space limit and the historical Snappy and Zstd fixtures. The focused codec test runs with `cargo test --manifest-path vendor/parquet/Cargo.toml --lib compression::tests::codecs_respect_declared_output_size`.
