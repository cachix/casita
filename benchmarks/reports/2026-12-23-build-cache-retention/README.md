# Standalone local build cache retention

**Keeping three queued builds reduced the live inventory from 4,096 to 64 logical objects during pressure eviction.** The 64 objects comprise three selected build trees, a permanent release and their files. All 45 files in the queued builds checked out byte for byte after their names were evicted.

## Results

The table shows median wall times for six fresh repositories per row. Eviction includes the root scan, checked removals and repeated vacuum passes. Cleanup is one additional vacuum after the hold is dropped.

| Evictable names | Hold | Live objects | Pressure vacuums | Eviction | Checkout | Cleanup |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1,024 | Full snapshot | 1,024 | 12 | 0.55 s | 8.21 ms | 226 ms |
| 1,024 | Three builds | 64 | 12 | 2.08 s | 6.60 ms | 223 ms |
| 4,096 | Full snapshot | 4,096 | 24 | 3.44 s | 8.42 ms | 456 ms |
| 4,096 | Three builds | 64 | 24 | 6.22 s | 6.10 ms | 277 ms |

Narrowing the hold took a median of 0.77 ms at 1,024 entries and 0.57 ms at 4,096. Publication happened before hold selection. Across both modes the median publication time was 349 ms for two batches and 1.34 s for eight batches.

The full hold kept every object live through pressure eviction. The selective hold let Casita collect 4,032 objects before checkout in the larger case. That shifted work into the pressure pass. Even including the final vacuum, median combined collection time was higher with selective retention at 4,096 entries, 6.50 s versus 3.86 s. These are medians of the per-run sums.

At 4,096 entries, eviction ranged from 3.18 to 6.94 s with selective retention and 3.20 to 4.12 s with the full hold. The median difference persisted in both run orders. The [follow-up profile](../2026-12-24-build-cache-vacuum/README.md) measures marking, pruning and pack reclamation in each vacuum on Btrfs and tmpfs.

## Workload and checks

Each build has 15 deterministic 4 KiB files and one directory. The cache names each file and directory separately. The first directory also gets a permanent release name. Each conditional commit publishes 512 cache entries with an absence check for every new name. The first commit includes the permanent name. Publication timings exclude generating and staging the data.

A reader looks up an early, middle and late build. It either keeps the original hold or calls `retain_only` on those three directory keys. Both cases use the local packed payload store and Turso metadata. Disk usage is held at a simulated 75% to drain all evictable names. This measures a complete drain. Real pressure can clear after an earlier batch.

The probe checks commit counts, the remaining name, the empty policy namespace, logical object counts and all three checkouts. It verifies how many objects the final vacuum removes and runs `fsck` after reopening. Logical counts alone do not measure free disk space. A retained catalog can still reference old packs.

## Samples and controls

[Build samples](builds.csv) contain raw nanoseconds. The table uses the `balanced` rows from three fresh processes. Each process runs the two hold modes in both orders at each size. The `smoke` rows are from the initial three runs with a fixed order. They are excluded from the medians above.

[Control samples](controls.csv) cover the separate `root-eviction` suite. Sixteen cache names share each small blob and no reader holds a snapshot. Evicting 4,096 names took a median of 4.12 s across three runs and used 24 vacuums. The scan of a repository with only 4,096 permanent names took 0.44 ms and removed none. These controls have a different object graph and no publication preconditions.

## Reproduction

The runs used a shared Linux x86-64 workstation with an AMD Ryzen 7 7840S, Btrfs and Rust 1.96.0. This was an optimized native build of the working tree based on `44cfd5c5ac6d` with the retention changes. Host load varied. The test binary SHA-256 was `af6aa70558493b557103ca06bc926295ce00ecf0bca09dbb86f436c690ec76e5`.

From the repository root with a resolved Cargo lockfile, build just the local probe and run the suites.

```sh
work=$(mktemp -d)
cargo test --release --locked -p casita --no-default-features \
  --features native,experimental --lib --no-run --message-format=json > "$work/build.jsonl"
probe=$(python3 -c 'import json, sys
print(next(r["executable"] for r in map(json.loads, sys.stdin) if r.get("executable")))' < "$work/build.jsonl")
python3 -m benchmarks.cli run build-cache-retention --probe-binary "$probe" \
  --iterations 2 --repetitions 3 --output "$work/builds.json"
python3 -m benchmarks.cli run root-eviction --probe-binary "$probe" \
  --iterations 1 --repetitions 3 --output "$work/controls.json"
```
