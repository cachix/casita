# Eviction batches under lower host load

**Pairing reached 255 releases sooner in all 48 comparisons.** This held at both cache sizes on both filesystems. Pairing also finished every 1,024-name drain sooner. For 4,096 names the full-drain result was less consistent, especially on Btrfs.

## Full drains

Each set contains six pairs per filesystem and cache size. The table shows how often pairing was faster and the median time it saved within a pair. A positive value means pairing took less time. Percentages are medians of the individual savings divided by the corresponding doubling times.

| Filesystem | Names | Set 1 | Set 2 | Both sets | Median saving across 12 pairs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Btrfs | 1,024 | 6 of 6, +714 ms | 6 of 6, +895 ms | 12 of 12 | 773 ms (37.9%) |
| Btrfs | 4,096 | 2 of 6, -51 ms | 5 of 6, +1,100 ms | 7 of 12 | 693 ms (10.9%) |
| tmpfs | 1,024 | 6 of 6, +127 ms | 6 of 6, +161 ms | 12 of 12 | 135 ms (24.7%) |
| tmpfs | 4,096 | 5 of 6, +504 ms | 6 of 6, +679 ms | 11 of 12 | 592 ms (17.5%) |

## Where the difference occurred

At 255 releases, pairing has completed five vacuums and doubling has completed eight. Both then use batches of up to 256. Comparing the same stopping point separates the savings from the [extra names pairing can release if pressure clears early](README.md#how-to-read-the-comparison).

| Filesystem | Cache size | Median saving through 255 names | Median saving after 255 names | Pairing faster after 255 |
| --- | ---: | ---: | ---: | ---: |
| Btrfs | 1,024 | 742 ms | 72 ms | 9 of 12 |
| Btrfs | 4,096 | 738 ms | 7 ms | 6 of 12 |
| tmpfs | 1,024 | 137 ms | 1 ms | 7 of 12 |
| tmpfs | 4,096 | 559 ms | 66 ms | 10 of 12 |

For each repository, subtract the time through 255 releases from the full time to get the time for the remaining batches. Compare those durations within each pair before taking the median. The medians for the two parts need not sum to the full-drain median.

The later batches explain why the full-drain result varied on Btrfs at 4,096 names. In set 1, pairing saved a median 395 ms through 255 releases but took 442 ms longer afterwards. In set 2, it saved 1,006 ms through 255 and another 93 ms afterwards. These samples support an early advantage. They give a weaker basis for predicting a full-drain speedup on disk.

## How quiet was the host?

We used the same shared workstation under lower load. We could not isolate it completely. Another workload ran during the first Btrfs comparison, so we kept every sample and repeated both filesystems. Before starting the second set, we observed 15 seconds with CPU activity below 12.5%, SSD utilization below 10%, and a one-minute load below 5 at the end of the interval.

| Set | Filesystem | CPU active before | SSD busy before | CPU active during | Mean one-minute load during | Peak one-minute load during |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | tmpfs | 9.2% | 8.5% | 18.6% | 3.17 | 4.59 |
| 1 | Btrfs | 8.0% | 4.7% | 14.7% | 5.00 | 11.00 |
| 2 | tmpfs | 5.0% | 0.6% | 11.0% | 7.15 | 10.39 |
| 2 | Btrfs | 8.7% | 1.6% | 15.0% | 3.97 | 6.26 |

Background I/O waits persisted. Even before each run, Linux reported at least one task waiting for I/O for 75% to 91% of the observation window. That statistic measures time with a stalled task. The SSD itself was busy for less than 9% of each baseline window. The measurements cannot isolate the effect of host load from other sources of variation.

## Method and load

Both sets reused the optimized probe from the [original experiment](README.md#reproduction) on the same 16-thread AMD Ryzen 7 7840S workstation. Its SHA-256 was `72e643a778628194cf4c390dba05ef5eb132e2fdebfe8a33d0d52b3cbcf3a986`. The driver was at `af4c57bd`. The workload runs locally with no external build tool.

Each set ran tmpfs and then Btrfs. Three fresh processes per filesystem each ran both schedules in both orders at each size. All 96 repositories retained the expected 64 logical objects, checked out all 45 files byte for byte and passed `fsck` after reopening. [Set 1](repeat-1.csv) and [set 2](repeat-2.csv) include every measured pair. Use the [reproduction commands](README.md#reproduction) twice with a fresh output directory each time.

[Host counters](host-load.csv) cover the 15 seconds before and after each filesystem run and the entire run, including setup and verification. During each run we sampled about every two seconds and weighted the readings by duration. CPU activity excludes idle and I/O wait time in `/proc/stat`. Device busy time comes from the NVMe busy counter in `/sys/block/nvme0n1/stat`. Pressure columns give the percentage of wall time during which at least one task was stalled according to Linux `/proc/pressure`. These counters include all host activity. The load columns give the one-minute system load average and its highest sampled value.
