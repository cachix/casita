# Measuring standalone file imports

On Casita main at `d5b4abf6`, the change saved one sync and about 8 KiB
each of reads and writes per small changed file. **Standalone imports did
not get consistently faster.** The 1,536-byte object used more CPU in
five of eight pairs. These cases measure a single regular file per import.

## Repeat on main

The [timings](main-timings.csv) cover eight alternating pairs on the
same 16-thread host as the earlier run. The one-minute load ranged from
6.94 to 11.11 at run start. Each variant ran alone on CPUs 2 and 12 at
nice level 12 with fresh temporary stores on tmpfs. Other host activity
continued. Both executables passed all 30 benchmark checks.

Values below are microseconds. Each run contributes the median of 12
samples after warmup, normalized per import. The before and after columns
give medians across runs. Savings are medians of the eight differences
within pairs, so their sign can differ from the difference of medians.
Positive savings favour the candidate.

| Backend and bytes | Wall before / after | Paired wall saving | Wall wins | CPU before / after | Paired CPU saving | CPU wins |
|---|---:|---:|---:|---:|---:|---:|
| Local 1,536 | 4,420 / 4,999 | -353 | 4/8 | 4,473 / 4,917 | -397 | 3/8 |
| Local 1,536 warm | 2,582 / 2,804 | -101 | 1/8 | 2,667 / 2,862 | -79 | 2/8 |
| Local 42,001 | 5,616 / 6,005 | 435 | 5/8 | 5,554 / 5,863 | 15 | 4/8 |
| Local 1 MiB | 10,837 / 12,430 | 574 | 5/8 | 10,918 / 11,445 | 110 | 5/8 |
| Memory 1,536 | 286 / 273 | -9 | 3/8 | 266 / 265 | -4 | 4/8 |
| Memory 65,535 | 550 / 460 | 36 | 5/8 | 473 / 455 | 44 | 5/8 |
| Memory 65,536 | 496 / 450 | 85 | 7/8 | 465 / 446 | 49 | 7/8 |
| Memory 65,537 | 451 / 505 | -29 | 4/8 | 419 / 461 | -14 | 4/8 |
| Memory 1 MiB | 3,815 / 3,548 | 22 | 4/8 | 3,558 / 3,425 | 94 | 5/8 |

Verification alone took 1,476 / 1,436 µs on the small object and
1,713 / 1,662 µs on the executable. It improved in five pairs for each.
Most time was still spent staging, publishing and retaining the file.
Both versions skipped payload measurement on a warm hit. The warm
wall-time regression in seven pairs warrants checking on an idle host.

The [three resource profiles per variant](main-resources.json) count
process-wide heap requests, syscall bytes and sync calls. Each cell gives
baseline and candidate medians. These counts include coordination traffic.
Syncs on tmpfs do not measure disk latency.

| Local input | Allocations | Requested bytes | Read bytes | Written bytes | Syncs |
|---|---:|---:|---:|---:|---:|
| 1,536 B | 3,901 / 3,673 | 1,939,155 / 1,711,310 | 52,198 / 44,006 | 88,059 / 79,819 | 32 / 31 |
| 1,536 B warm | 2,261 / 2,255 | 1,186,366 / 1,185,296 | 46,956 / 46,956 | 52,436 / 52,420 | 17 / 17 |
| 42,001 B | 4,331 / 4,100 | 3,121,376 / 2,964,101 | 94,251 / 86,059 | 137,544 / 129,296 | 42 / 41 |
| 1 MiB | 4,931 / 4,701 | 12,401,847 / 10,970,067 | 1,105,544 / 1,097,766 | 628,490 / 624,490 | 47 / 47 |

The earlier increase in heap bytes at 42,001 bytes did not repeat.
The 1 MiB case made seven extra opens and showed no net sync saving.
All changed inputs went from one general tree encoding to zero. The
candidate still read every payload byte during verification.

## What changed

Filesystem imports need the canonical NAR SHA-256 and size. Previously
Casita opened the stored blob, ran the general tree encoder and hashed
the buffered output. It created no archive on disk.

For a regular root needing just those two facts, Casita now asks
`nix-archive` for the two empty file encodings once per process. It saves
the SHA-256 state before the contents length and the closing token for
each executable mode. Each fresh measurement hashes the length, verified
stored bytes, alignment padding and closing token. Payload scratch
space is bounded by the smaller of the file size and 64 KiB, with a
one-byte minimum for the EOF check. The second 64 KiB buffer is gone.
Directories, extra hash domains, scans and explicit scrubs keep the full
encoder. A warm association reads zero payload bytes for measurement.
Standalone filesystem intake still reads its source.

Using only the incoming bytes would miss damage when deduplication reuses
an existing blob. The candidate still authenticates stored bytes through
EOF and checks their length. It checks closure completeness and physical
availability before reuse. When the storage backend can identify the
immutable files that hold the content, the availability walk returns this
list as a witness. On a miss it now shares the measured facts' atomic
edit, after the generation check. A rejected generation or a digest
conflict cannot install the pending witness. Existing quarantine, native
audit, retention, root publication and GC mechanisms remain in place.

## Earlier comparison at `a2cf5160`

These measurements predate the EOF pinning and Turso changes on main.

### Measured work

Each cell gives baseline and candidate medians from three runs of the
[Linux profiler](profile.py). [All counts](resources.json) include
background work in the process during each import. Heap figures count
requests, including the full requested size of reallocations. Syscall
bytes include metadata and coordination traffic. These tmpfs runs count
sync calls and give no measure of physical device latency.

| Repository and input | Allocations | Requested bytes | Read bytes | Written bytes | Syncs |
|---|---:|---:|---:|---:|---:|
| Local 1,536 B | 4,243 / 4,007 | 1,934,092 / 1,802,495 | 52,198 / 44,006 | 88,083 / 79,827 | 32 / 31 |
| Local 1,536 B warm | 2,564 / 2,556 | 1,267,837 / 1,266,687 | 46,956 / 46,956 | 52,436 / 52,436 | 17 / 17 |
| Local 42,001 B | 4,667 / 4,439 | 2,641,036 / 3,059,918 | 94,251 / 86,059 | 137,568 / 129,328 | 42 / 41 |
| Local 1 MiB | 5,358 / 5,125 | 12,529,725 / 11,097,609 | 1,106,786 / 1,098,594 | 641,250 / 632,994 | 50 / 49 |
| Memory 1,536 B | 258 / 243 | 366,208 / 232,328 | 1,536 / 1,536 | 80 / 80 | 0 / 0 |

The 42,001-byte case made 228 fewer requests but requested about 419 KB
more in the median. Baseline totals ranged from 2.64 to 3.21 MB, and
the candidate ranged from 3.05 to 3.18 MB. The measurements do not
isolate the cause. The separate 64 KiB request count fell from five to
three in that case.

The local database used to perform a separate edit for each new witness
and another to merge facts. The code now makes one edit for this pair.
That count concerns verification only. The import also stages the blob,
publishes unrooted content and obtains a retained reader. In memory,
where the payload backend supplies no reusable witness, the 1,536-byte
case saved 15 allocations and 133,880 requested bytes. The allocation
increase from 65,536 to 65,537 bytes remained about 132 KB in both
variants. The benchmark includes both sizes and 65,535 bytes.

### Casita timing

The [timings](timings.csv) contain eight alternating pairs on an AMD
Ryzen 7 7840S with 16 logical CPUs under concurrent compiler load.
The one-minute load average ranged from 20.17 to 33.39 at run start.
Each value is the median of 12 Criterion samples after warmup, with each
sample divided by its own iteration count. The table gives the median of
the eight run values in milliseconds. Savings are medians of differences
within pairs. Positive savings favour the candidate.

| Repository and input | Wall before / after | Paired wall saving | CPU before / after | Paired CPU saving | CPU wins |
|---|---:|---:|---:|---:|---:|
| Local 1,536 B | 8.40 / 8.57 | -0.36 | 7.81 / 7.72 | 0.10 | 4/8 |
| Local 1,536 B warm | 4.99 / 5.51 | -0.57 | 4.74 / 5.03 | -0.27 | 2/8 |
| Local 42,001 B | 10.45 / 10.63 | -0.12 | 9.67 / 9.10 | 0.40 | 6/8 |
| Local 1 MiB | 28.34 / 28.85 | 2.10 | 19.08 / 18.63 | 0.70 | 7/8 |
| Memory 1,536 B | 1.02 / 0.98 | 0.11 | 0.53 / 0.52 | 0.02 | 5/8 |

For the small local object the verification interval, including metadata,
fell from 2.52 ms to 2.08 ms. It improved in all eight pairs with a
median paired saving of 0.28 ms. The full import improved in only three
wall pairs. The warm case was slower in six pairs even though the
verification interval barely changed and both versions skipped hashing.
Staging, publication and retention still account for most of this cost.
The 1 MiB memory case saved a median 0.19 ms of paired CPU and was
faster in five of eight pairs.

## Reproduction

Use the [permanent cases](../../README.md#standalone-filesystem-imports).
Start with two separate checkouts at `d5b4abf6` for the repeat on main
or `a2cf5160` for the earlier run. Copy the candidate
`crates/casita/benches/nar_associations.rs`
into both. Copy the candidate `crates/casita/src/nar.rs` and the changed
files under `crates/casita/src/nar/` into the second checkout only.
Use the same lockfile and Rust toolchain in both.
The measured benchmark used Rust 1.97.1, the
previous trait solver for Casita, the release profile and matching
dependencies. The candidate replayed Cargo's rustc commands with an
independent output directory. The repeat on main replayed both builds
with matching dependencies and `-Znext-solver=no -Zthreads=1
-Zno-parallel-backend` for Casita. In each checkout build the bench and
save the executable printed by Cargo as `base-bench` or `after-bench` in
a shared results directory. From the candidate checkout set `work` to
that absolute directory path. Choose available CPUs on the test host.

```bash
cargo bench -p casita --no-default-features --features native,experimental --bench nar_associations --no-run
export TMPDIR=/dev/shm
report=benchmarks/reports/2026-12-29-direct-file-imports
for side in base after; do
  CRITERION_HOME="$work/check-$side" "$work/$side-bench" --test
done
nice -n 12 taskset -c 2,12 python3 -B "$report/paired.py" "$work/main-timings.csv" \
  --binaries "$work/base-bench" "$work/after-bench"
for i in 1 2 3; do
  if (( i % 2 )); then order="base after"; else order="after base"; fi
  for side in $order; do
    nice -n 12 taskset -c 2,12 python3 -B "$report/profile.py" \
      "$work/$side-bench" > "$work/$side-profile-$i.json"
  done
done
# Recheck the recorded timing matrix without running benchmarks.
python3 -B "$report/paired.py" "$report/main-timings.csv"
```

The profiler runs the same nine cases in test mode under Valgrind and
strace separately. It limits counting to the marked import windows.
Every import checks its digest, length, hit status and measured bytes.
Each sample ends with a full authenticated scrub outside the timer.
