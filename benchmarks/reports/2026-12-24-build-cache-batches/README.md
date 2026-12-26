# Comparing build cache eviction batches

**Pairing saved three vacuums, but neither schedule consistently finished a 4,096-name drain faster.** Pairing reduced the vacuum count from 24 to 21 at 4,096 names and from 12 to 9 at 1,024. It also skipped opportunities to stop after 3, 15 and 63 releases. If pressure clears then, the cost is 4, 16 or 64 additional names respectively.

## Elapsed time

Each row covers six pairs of fresh repositories. The two time columns are independent medians in seconds. Savings are the median of the six differences within pairs, calculated as doubling time minus pairing time. Positive savings favor pairing. All checkpoints in this table release the same number of names under both schedules.

| Filesystem | Cache size | Names released | Doubling (s) | Pairing (s) | Median saving (s) | Pairing faster |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Btrfs | 1,024 | 255 | 4.68 | 3.45 | +1.02 | 5 of 6 |
| Btrfs | 1,024 | 1,024 | 6.65 | 6.74 | +0.25 | 3 of 6 |
| Btrfs | 4,096 | 127 | 5.87 | 4.05 | +1.72 | 5 of 6 |
| Btrfs | 4,096 | 255 | 6.73 | 5.77 | +1.38 | 4 of 6 |
| Btrfs | 4,096 | 4,096 | 23.17 | 19.64 | -0.62 | 3 of 6 |
| tmpfs | 1,024 | 255 | 1.06 | 0.45 | +0.62 | 6 of 6 |
| tmpfs | 1,024 | 1,024 | 1.49 | 0.71 | +0.72 | 6 of 6 |
| tmpfs | 4,096 | 127 | 2.42 | 1.57 | +0.70 | 6 of 6 |
| tmpfs | 4,096 | 255 | 2.79 | 1.91 | +0.61 | 6 of 6 |
| tmpfs | 4,096 | 4,096 | 6.40 | 5.96 | +0.24 | 3 of 6 |

The host was heavily loaded. For a full 4,096-name drain on Btrfs, pairing ranged from about 6.9 s slower to 9.6 s faster. The difference between the two independent medians is especially misleading here. Pairing saved a median 4.89 s when doubling ran first and took 4.35 s longer when pairing ran first. In [two repeats under lower load](lower-load.md), pairing reached 255 releases sooner in all 48 comparisons. It finished the full 4,096-name drain sooner in 7 of 12 Btrfs pairs and 11 of 12 tmpfs pairs.

## How to read the comparison

Both schedules first remove one root. Doubling continues with 2, 4, 8, 16, 32, 64 and 128. Pairing combines adjacent steps into 6, 24 and 96, then removes 128. Both continue in batches of up to 256. The test-only loop uses the same candidate scan, checked root removals and vacuum for both schedules. It omits disk probes and concurrent writers to isolate the schedules.

A recovery goal is the number of oldest names that would have to disappear for pressure to clear. The benchmark drains each repository, measuring cumulative time after each vacuum. For each possible goal, it looks up the first measured vacuum at or beyond that goal. This models recovery by name count. It does not predict the number of physical bytes freed or when a real disk would fall below the recovery threshold.

| Recovery goal | Doubling releases | Pairing releases | Extra names with pairing | Vacuums saved |
| --- | ---: | ---: | ---: | ---: |
| 1 | 1 | 1 | 0 | 0 |
| 2 to 3 | 3 | 7 | 4 | 0 |
| 4 to 7 | 7 | 7 | 0 | 1 |
| 8 to 15 | 15 | 31 | 16 | 1 |
| 16 to 31 | 31 | 31 | 0 | 2 |
| 32 to 63 | 63 | 127 | 64 | 2 |
| 64 to 127 | 127 | 127 | 0 | 3 |
| 128 to 255 | 255 | 255 | 0 | 3 |

Above 255, both schedules stop at the same release count and pairing saves three vacuums. At a goal of 32, pairing releases 95 names beyond the goal and doubling releases 31 beyond it. The difference is 64.

## Workload and samples

Each fresh repository uses the [standalone build cache workload](../2026-12-23-build-cache-retention/README.md) with a permanent release and three selected builds under `retain_only`. The timer starts before candidate selection and ends after the relevant vacuum. Publication, narrowing, checkout and final cleanup are outside it. All 48 repositories retained exactly 64 live logical objects after eviction. Each verified all 45 checked-out files byte for byte, dropped the hold, vacuumed again and passed `fsck` after reopening.

[Sample rows](samples.csv) give the cumulative nanoseconds through each release count. Blank cells indicate that a schedule did not stop at that count. Pair rows by filesystem, name count, repetition and iteration. Each of three fresh processes ran both schedules in both orders at each size. We ran tmpfs first, followed by Btrfs. The initial smoke check is excluded.

## Reproduction

The measurements used Rust 1.96.0 on a shared Linux host with an AMD Ryzen 7 7840S. The optimized probe had SHA-256 `72e643a778628194cf4c390dba05ef5eb132e2fdebfe8a33d0d52b3cbcf3a986`. The probe was built with the comparison applied to `d69b9c79` before the concurrent policy change in `61980e67`. Both schedules are explicit and independent of that change.

Run from the repository root with a resolved Cargo lockfile. Substitute suitable temporary directories after checking their filesystems.

```sh
findmnt -no FSTYPE --target /dev/shm
findmnt -no FSTYPE --target /tmp
work=$(mktemp -d)
cargo test --release --locked -p casita --no-default-features \
  --features native,experimental --lib --no-run --message-format=json > "$work/build.jsonl"
probe=$(python3 -c 'import json, sys
print(next(r["executable"] for r in map(json.loads, sys.stdin) if r.get("executable")))' < "$work/build.jsonl")
TMPDIR=/dev/shm python3 -m benchmarks.cli run build-cache-batches --probe-binary "$probe" \
  --iterations 2 --repetitions 3 --output "$work/tmpfs.json"
TMPDIR=/tmp python3 -m benchmarks.cli run build-cache-batches --probe-binary "$probe" \
  --iterations 2 --repetitions 3 --output "$work/btrfs.json"
python3 benchmarks/reports/2026-12-24-build-cache-batches/export_samples.py \
  "$work/btrfs.json" "$work/tmpfs.json" > "$work/samples.csv"
```
