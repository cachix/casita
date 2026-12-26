# Where build cache eviction spends its time

**The extra time with a selective hold went into reclaiming objects during eviction.** At 4,096 evictable names on Btrfs, narrowing the hold took 0.60 ms and scanning the candidates took 11 ms. The selective hold let Casita reclaim 4,032 logical objects before checkout. It ran a logical prune in 22 of 24 vacuums and compacted packs 29 times. The full snapshot kept everything reachable and skipped both operations throughout the pressure pass.

## Pressure and cleanup

Times are medians in milliseconds across six fresh repositories per hold, size and filesystem. Pressure includes the candidate scan, root removal and vacuums. Cleanup is one separate vacuum after checkout and release of the hold. Narrowing the hold happens before pressure starts.

| Filesystem | Names | Vacuums | Full pressure | Selective pressure | Full cleanup | Selective cleanup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Btrfs | 1,024 | 12 | 515 | 2,051 | 211 | 207 |
| Btrfs | 4,096 | 24 | 3,032 | 6,669 | 359 | 282 |
| tmpfs | 1,024 | 12 | 285 | 418 | 29 | 18 |
| tmpfs | 4,096 | 24 | 2,196 | 2,218 | 82 | 34 |

On Btrfs, selective pressure took longer in all six pairs at each size. At 4,096 names the paired difference ranged from 1.24 to 6.05 s with a median of 3.45 s. Adding the cleanup vacuum reduced the median paired difference to 3.40 s. On tmpfs at 4,096 names each hold won three pairs. Selective marking saved a median 741 ms per pair there, enough to offset most of the extra work.

## Btrfs at 4,096 names

Each row sums a phase across the pressure pass before taking the median. The last column is the median of the six within-pair differences, selective minus full. Independent medians need not add up to the median total.

| Phase | Full (ms) | Selective (ms) | Paired change (ms) |
| --- | ---: | ---: | ---: |
| Scan candidates | 12 | 11 | 0 |
| Remove roots | 293 | 300 | +13 |
| Admit collector | 127 | 136 | -10 |
| Mark logical objects and physical storage | 1,777 | 1,125 | -665 |
| Prune logical objects | 0 | 1,165 | +1,165 |
| Sweep payloads | 1 | 1,056 | +1,055 |
| Commit catalog | 1 | 758 | +757 |
| Finish payload collection | 157 | 983 | +795 |
| Reclaim payload metadata | 113 | 466 | +356 |
| Release deletion claims | <1 | 113 | +113 |
| Other vacuum time | 410 | 152 | -289 |

Two measurements help explain the cost of the writes. They overlap the phases above.

- The pin journal issued 265 `sync_all` calls under the selective hold and 50 under the full hold. Their summed durations were 2,047 and 523 ms respectively. The paired increase was 1,411 ms. On tmpfs both medians were below 1 ms. These are elapsed times inside journal appends only. They exclude other file syncs.
- Pack compaction occupied 916 ms of the selective sweep. Writing replacement packs occupied 558 ms and writing markers occupied 422 ms, compared with 35 ms copying data and 11 ms sealing packs. Each measure counts overlapping intervals of the same kind once. Different kinds of work can overlap.

## What to try next

The first eight batches removed just 255 of 4,096 names but consumed a median 38% of selective vacuum time on Btrfs (2.47 s). At 1,024 names the same batches took 70% (1.28 s). Test growing batches faster after the first single-root attempt while keeping the 256-root cap and the existing durability checks. Include cases where the disk recovers early and measure extra roots removed as well as time saved. This profile leaves eviction behavior unchanged.

## Method and checks

The [standalone workload](../2026-12-23-build-cache-retention/README.md) uses local packed storage and Turso. It publishes build trees and compiler outputs in conditional batches, mixing permanent and evictable names in the first batch. One release is permanent. After looking up three build trees, a reader either holds the whole snapshot or calls `retain_only` on those trees. We keep the simulated disk usage at 75% to drain all evictable names. Ordinary eviction can stop sooner.

Each of the 48 fresh repositories passed the publication, policy, inventory and cleanup checks. All 45 files in the three builds checked out byte for byte after eviction. Reopening and running `fsck` succeeded in every case. The selected hold left 64 live logical objects at both sizes. The full hold left 1,024 or 4,096. Those counts do not measure free disk space.

[Samples](samples.csv) contain one pressure row and one post-checkout cleanup row per fixture. Each filesystem ran three fresh processes. Each process tested both sizes with the full hold first, then both with the selected hold first. Pair rows by filesystem, repetition, iteration and name count. Durations ending in `_ns` are nanoseconds. The `narrow_ns` column records `retain_only` separately on selective pressure rows. The JSON output also contains each vacuum under `samples[].profiles` and the original events in `stdout`.

## Reproduction

The runs used commit `3943d7180c6c`, Rust 1.96.0 and an AMD Ryzen 7 7840S on a shared Linux host. The optimized test binary had SHA-256 `ab1ed06f42e126c5863c005994bce46984a3ce1be4a2c5a1bef76c497c3745c4`. We ran tmpfs first, then Btrfs. Host load varied. The filesystem comparison changes more than sync latency, so it cannot isolate the cost of a single operation. Use `build-cache-retention` for end-to-end measurements without the tracing subscriber.

Run from the repository root with a resolved Cargo lockfile. Check the filesystems first and substitute suitable temporary directories if needed.

```sh
findmnt -no FSTYPE --target /dev/shm
findmnt -no FSTYPE --target /tmp
work=$(mktemp -d)
cargo test --release --locked -p casita --no-default-features \
  --features native,experimental --lib --no-run --message-format=json > "$work/build.jsonl"
probe=$(python3 -c 'import json, sys
print(next(r["executable"] for r in map(json.loads, sys.stdin) if r.get("executable")))' < "$work/build.jsonl")
TMPDIR=/dev/shm python3 -m benchmarks.cli run build-cache-vacuum --probe-binary "$probe" \
  --iterations 2 --repetitions 3 --output "$work/tmpfs.json"
TMPDIR=/tmp python3 -m benchmarks.cli run build-cache-vacuum --probe-binary "$probe" \
  --iterations 2 --repetitions 3 --output "$work/btrfs.json"
python3 benchmarks/reports/2026-12-24-build-cache-vacuum/export_samples.py \
  "$work/btrfs.json" "$work/tmpfs.json" > "$work/samples.csv"
```
