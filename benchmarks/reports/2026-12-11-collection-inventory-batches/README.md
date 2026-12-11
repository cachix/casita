# Collection inventory batches

Collection planning tests logical objects, manifests, pinned payloads, stale
payload candidates and stored chunks against its live, pinned and manifest
inventories, and builds those inventories by inserting keys. Upstream did both
one key at a time. Once an inventory spills to disk, every membership answer and
every insert (which first tests membership) is its own blocking disk job.

This report compares three builds of the same probe:

- **upstream**: `main` at `a4e2e5f`;
- **membership**: batched membership checks only;
- **candidate**: batched membership checks and batched inventory inserts. Live
  chunk digests are buffered across payloads, sorted and deduplicated before
  each insert.

It supersedes the [2026-10-09 comparison](../2026-10-09-collection-membership/README.md),
which measured membership batching alone against `9d7a2f4` on another host.

## Method

`benchmark run collection-inventory` times the whole collection plan of one live
directory with shared edges and five orphans, using memory metadata and chunked
payloads, then audits the plan and a full sweep. Memory limits cover forced
spill (17 keys), the live-object set boundary (files, files plus one, files plus
two) and an in-memory control (16 × files + 128).

All three builds compile the same `collection_inventory_tests.rs`. Each round
runs every build's probe once through the suite, two repetitions per case, and
the build order rotates so each build runs first, second and third twice. Each
case runs in a fresh process with spill files on tmpfs. All 720 samples passed
the suite's correctness gates, and the three builds opened the same number of
spill files in every case.

## 8,192 files

Times are the median of six round medians. Ratios are the median of six paired
rounds, with their range and the number of rounds in which the numerator build
was faster:

| Memory limit | Spill files | Upstream ms | Membership ms | Candidate ms | Candidate / upstream | Candidate / membership |
|---|---:|---:|---:|---:|---|---|
| 17 keys | 5 | 2,407.7 | 2,072.1 | 1,605.9 | 0.690 (0.606–0.735), 6 of 6 | 0.803 (0.710–0.881), 6 of 6 |
| files + 0 | 5 | 1,043.6 | 610.9 | 580.6 | 0.569 (0.502–0.638), 6 of 6 | 0.951 (0.689–1.056), 5 of 6 |
| files + 1 | 4 | 956.2 | 497.2 | 437.8 | 0.450 (0.433–0.532), 6 of 6 | 0.891 (0.715–0.967), 6 of 6 |
| files + 2 | 2 | 503.3 | 288.2 | 256.2 | 0.519 (0.459–0.536), 6 of 6 | 0.912 (0.855–0.951), 6 of 6 |
| in memory | 0 | 85.1 | 77.2 | 84.7 | 0.949 (0.809–1.120), 4 of 6 | 0.917 (0.853–1.445), 4 of 6 |

- Spilled plans take 0.45–0.69 times as long as upstream, faster in every round.
- Batched inserts add most where the inventories spill earliest: with 17 keys in
  memory the candidate takes 0.80 times as long as membership alone. At the
  live-object boundary they take 0.89–0.95 times as long.
- In-memory controls differ by less than their round-to-round spread.
- Median process RSS over all 8,192-file samples is 106.1 MiB upstream,
  100.9 MiB membership and 100.7 MiB candidate. At each memory limit the builds'
  ranges overlap.

## 255 to 257 files

These plans take 2–77 ms, and single slow samples move paired ratios by more
than the effect. Spilled plans take 0.59–0.73 times as long as upstream; the
full table is in `results.json`.

With 17 keys in memory the candidate takes 0.78–0.85 times as long as membership
alone. At the live-object boundary of 256 files the six-round series showed the
candidate 1.11–1.19 times as slow as membership, faster in only one or two
rounds. A tighter check interleaved the two probes for twelve pairs per limit at
a load average of about two: the candidate's medians were 23.2 ms against
24.7 ms at 256 keys, and 18.4 ms against 19.4 ms at 257. The small-case
difference is within noise in this series, not a regression.

## Rejected: per-payload batches

Inserting each payload's chunk list as its own batch was also measured. A batch
probes storage for every key before inserting any, so a chunk repeated in one
payload pays one lookup per copy, where single inserts find the repeats in
memory. This fixture's payloads repeat one 1 KiB chunk, so per-payload batches
were slower than membership alone at 8,192 files and the live-object boundary in
all six rounds (ratio 1.09–1.76, at load averages of 10–45). The candidate
instead buffers digests across payloads and deduplicates each batch.
`results.json` keeps that series under `per_payload_batches`.

## Build and host

- Upstream: `a4e2e5f`, `crates/casita` tree `d7fe72b` with the probe file and
  its module declaration added. Membership: tree `fbf1f7f` with the same probe
  file. Candidate: tree `731232e`.
- Each built with `cargo test --release --features cli --lib --no-run` in its
  own target directory, rustc 1.96.0 (ac68faa20 2026-05-25), one untracked
  lockfile. `results.json` records every probe's SHA-256.
- AMD Ryzen AI 9 HX 370 (12 cores, 24 threads), Linux 7.3.7, pinned to
  `taskset -c 14-19`. The workstation is shared; each run's load average is in
  `results.json`, and was 3–6 during the measured series.

## Reproduce

```sh
cargo test --release --features cli --lib --no-run
TMPDIR=/dev/shm/collection-inventory taskset -c 14-19 benchmark run collection-inventory --profile standard --repetitions 2 --no-build --probe-binary <probe> --output <run>.json
```
