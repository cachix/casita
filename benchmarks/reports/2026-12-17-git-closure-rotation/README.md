# Git closure writer rotation on 2026-12-17

At 131,072 files the candidate used less memory during the cold import
in all five pairs against upstream. Median peak RSS fell from 543.2 to
393.3 MiB. The median paired reduction was 27.6% against upstream and
26.3% against the parent. Cold time fell 3.6% against upstream, with two
pairs slower. The whole process, including subsequent imports and
verification, had a 3.5% higher median paired peak.

At 32,768 files no writer rotated, yet median cold peak RSS rose 1.1%
against the parent and 8.2% against upstream. At 32,769 files the first
rotation coincided with increases of 6.7% and 4.6% respectively. These
comparisons cannot isolate how much of either increase came from the
rotation itself. The full stack took longer in all five pairs against
upstream at 32,769 files. At 65,536 and 131,072 files all twenty pairs
used less peak memory during the cold import.

## Cold imports

The parent comparison isolates writer rotation. The upstream comparison
includes cancellation and the mutation API changes. Each percentage is the
median of five paired changes, computed as `100 × (candidate / baseline − 1)`.
Brackets show the smallest and largest changes in percent. Negative values
mean less memory, less time or fewer bytes written.

| Baseline | Files | Import peak RSS | Import time | Write change (MiB) |
| --- | ---: | ---: | ---: | ---: |
| Parent | 32,768 | +1.1% [−3.1, +13.7] | −9.6% [−17.1, +9.4] | <0.01 |
| Parent | 32,769 | +6.7% [−14.5, +22.3] | −10.1% [−12.3, −1.0] | +0.04 |
| Parent | 65,536 | −12.5% [−23.2, −0.7] | −1.9% [−15.2, +6.7] | −51.49 |
| Parent | 131,072 | −26.3% [−29.3, −12.6] | −2.8% [−8.9, +17.0] | −272.36 |
| Upstream | 32,768 | +8.2% [−4.7, +13.0] | −10.0% [−23.3, +31.1] | <0.01 |
| Upstream | 32,769 | +4.6% [−3.0, +14.3] | +5.4% [+0.8, +9.0] | +0.04 |
| Upstream | 65,536 | −6.5% [−15.3, −0.7] | −6.0% [−12.0, +0.7] | −51.49 |
| Upstream | 131,072 | −27.6% [−29.8, −13.1] | −3.6% [−6.7, +3.0] | −272.36 |

RSS is the Linux resident high-water mark reset just before each import.
It includes pages already resident at that point. The timer covers the
import through its returned reader. The last column is the median paired
difference in `/proc/self/io` `wchar`, which counts bytes passed to write
calls, including metadata and staging pins. It does not measure disk traffic.

## Reuse and whole-process memory

The same process reimports the selected root, reuses its subtree under
a new root, then imports a wide tree sharing the original blobs. These
operations never rotated. The probe retains the results of earlier
imports while it runs the later ones.

All 80 processes reached their highest RSS during or after the final
wide-delta import. In 36 processes the peak was already visible at the
end of that import. In the other 44 it rose further before exit. This
leaves the cold-import peak below the process peak in every run. At
65,536 files the median cold peak fell 6.5% against upstream while the
whole-process peak rose in all five pairs, by 8.6% at the median.

Timing varied even without rotation. For the 32,768-file wide delta
against the parent, the median slowdown was 41.9%, with individual
pairs ranging from 41.0% faster to 57.8% slower. These data do not
establish a general speedup.

The first three columns of changes below are wall times. The last is
peak RSS over setup, all four imports and audits.

| Baseline | Files | Warm | Subtree delta | Wide delta | Process peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| Parent | 32,768 | +15.6% [−12.9, +67.8] | −5.1% [−15.0, +2.1] | +41.9% [−41.0, +57.8] | −0.9% [−5.9, +18.2] |
| Parent | 32,769 | +14.8% [−28.6, +29.1] | −1.4% [−38.5, +1.3] | +8.2% [−32.3, +85.0] | −9.2% [−21.6, +20.7] |
| Parent | 65,536 | +25.2% [−26.0, +39.2] | −3.4% [−43.6, +11.0] | −18.8% [−25.7, +1.9] | −5.6% [−16.6, +17.0] |
| Parent | 131,072 | −23.9% [−35.7, +10.1] | −1.8% [−3.7, +22.7] | −5.2% [−8.9, +8.5] | +4.3% [−13.1, +12.8] |
| Upstream | 32,768 | +8.5% [−17.7, +13.2] | −0.1% [−10.6, +1.1] | −9.0% [−24.3, +66.1] | +12.5% [−9.0, +17.4] |
| Upstream | 32,769 | −6.2% [−34.8, +9.1] | +1.4% [−3.6, +2.1] | −18.4% [−33.2, −5.0] | −0.1% [−12.1, +7.4] |
| Upstream | 65,536 | +1.6% [−22.4, +37.8] | −3.6% [−11.0, +87.3] | +15.8% [−23.8, +59.7] | +8.6% [+0.6, +10.5] |
| Upstream | 131,072 | −7.7% [−29.3, +59.8] | −5.4% [−17.8, +2.5] | −3.6% [−24.4, +30.9] | +3.5% [−11.5, +10.9] |

## Checks and reproduction

All 160 operation pairs agreed on root identity, imported and reused
object counts, source bytes and blob witness counts. Each import passed
exhaustive closure verification. Cold imports rotated 0, 1, 1 and 3 times
in increasing file-count order. Both baselines recorded zero rotations.

The separate `mutation-rotation` workload published 64 objects per batch.
At 17 batches the peak was 512 objects per rotating writer and 1,088 with
one long-lived writer. Rotation used one mutation admission and separate
sessions used three. The `git-closure-import-links` workload rotated on the
ninth tree at or above the configured link limit. It used limits of 64 and
4,096 to exercise the same boundary as the production limit of 1,000,000.

The [build manifest](build.json) records the commit IDs at build time.
The source digests identify upstream (`e8d87d5cb840`), the parent with
the rotation API (`15b5c8b446e0`) and the candidate that uses it
(`2364534e5e83`). Adding this report and editing documentation and commit
messages changed commit IDs while preserving the measured sources.
All three builds used Rust 1.96.0, the same lockfile and the 32 MiB source
window. Only the benchmark portion of the integration test was replaced
in the baseline snapshots. Each used a separate Cargo target directory.

Follow the [build and run instructions](../../README.md#git-closure-writer-rotation).
We used loose 1 KiB blobs, a local repository on tmpfs, concurrency 16 and
a 64 MiB byte budget on a shared AMD EPYC 9454P running Linux 6.18.42.
Each process ran one fixture. Alternating baseline-first and candidate-first
pairs shared the same four CPUs. The six jobs ran concurrently on distinct
CPU groups. Run the standard command once per row with these options.

| Baseline | `--counts` | `--cpu-affinity` |
| --- | --- | --- |
| Parent | `32768,32769` | `36,37,38,39` |
| Parent | `65536` | `6,7,8,9` |
| Parent | `131072` | `12,13,14,15` |
| Upstream | `32768,32769` | `18,19,20,21` |
| Upstream | `65536` | `24,25,26,27` |
| Upstream | `131072` | `30,31,32,33` |

Each result filename starts with `paired-` followed by the baseline name
in lowercase and the first file count, for example `paired-parent-32768.json`.
The manifest hashes the uncompressed files. To check `source_sha256` after
installing the common probe, run this command at each source root.

```sh
{
  find crates/casita/src -type f
  printf '%s\n' Cargo.toml crates/casita/build.rs crates/casita/Cargo.toml \
    crates/casita/tests/git_closure_import.rs
} | LC_ALL=C sort | xargs sha256sum | sha256sum
```
