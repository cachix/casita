# Verified manifest requests

An unscoped verified read uses one manifest GET and no HEAD for every
layout the current writer produces. This includes a single chunk with
no manifest. Legacy flat manifests reuse the first 64 rows and fetch
the remainder in batches of 256. Scoped proof streams such as
`Repository::open_verified` are outside this comparison.

With 1 ms of simulated latency per GET or HEAD, sequential reads of
bare 1 KiB chunks took 33% less time and reads of two-chunk blobs took
50% less time. With 64 concurrent readers, the reductions were 29% and
46%. At 63 and 64 chunks, the same three saved requests made up a
smaller fraction of the total, and time fell by 3.7% and 3.5%.

At 65 chunks the writer switches to pages. Both versions fetched the
same 56-byte descriptor in one request. With simulated latency the PR
was faster in two of four pairs. The ratios ranged from 0.992 to 1.006.

## Requests per read

Each build read the first blob twice on `memory-loose` and checked that
both reads issued the same requests. These are the second read's counts.
The smoke run and all four timed runs agreed in every case. The first
two columns of counts include only the manifest. The last counts all
object-store requests, including reads of chunks, pages and outboards.
Flat and paged layout sizes are in 1 KiB chunks.

| Layout | Upstream GET + HEAD | PR GET + HEAD | All requests |
| --- | ---: | ---: | ---: |
| Empty | 2 + 1 | 1 + 0 | 3 → 1 |
| Bare, 1 KiB | 1 + 1 | 1 + 0 | 3 → 2 |
| Flat, 2 | 3 + 1 | 1 + 0 | 6 → 3 |
| Flat, 63 | 3 + 1 | 1 + 0 | 71 → 68 |
| Flat, 64 | 3 + 1 | 1 + 0 | 72 → 69 |
| Paged, 65 | 1 + 0 | 1 + 0 | 74 → 74 |
| Legacy flat, 65 | 3 + 1 | 2 + 0 | 74 → 72 |
| Legacy flat, 256 | 3 + 1 | 2 + 0 | 276 → 274 |
| Legacy flat, 257 | 4 + 1 | 2 + 0 | 279 → 276 |
| Legacy flat, 320 | 4 + 1 | 2 + 0 | 345 → 342 |
| Legacy flat, 321 | 4 + 1 | 3 + 0 | 347 → 345 |
| Bare, 1 B | 1 + 1 | 1 + 0 | 3 → 2 |
| Bare, 16,383 B | 1 + 1 | 1 + 0 | 3 → 2 |
| Bare, 16,384 B | 1 + 1 | 1 + 0 | 3 → 2 |
| Bare, 16,385 B | 1 + 1 | 1 + 0 | 5 → 4 |
| Bare, 32,768 B | 1 + 1 | 1 + 0 | 5 → 4 |

## Simulated request latency

Each iteration opens and reads 64 prepared blobs through authenticated
EOF. `memory-get-1ms` adds a 1 ms timer to each GET and HEAD. Actual
elapsed time depends on timer scheduling. This models request overhead
and does not measure S3 throughput.

Times are medians of the four Criterion medians in milliseconds per
iteration. The ratio is the median of the four within-pair PR/upstream
ratios. Range shows the smallest and largest paired ratios. Lower is
faster. The last column counts faster pairs before rounding.

| Layout | Readers | Upstream ms | PR ms | Ratio | Range | Faster |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Empty | 1 | 401.327 | 134.099 | 0.334 | 0.334–0.337 | 4/4 |
| Empty | 64 | 6.766 | 2.483 | 0.367 | 0.363–0.376 | 4/4 |
| Bare, 1 KiB | 1 | 401.569 | 268.156 | 0.668 | 0.663–0.680 | 4/4 |
| Bare, 1 KiB | 64 | 7.331 | 5.161 | 0.707 | 0.701–0.711 | 4/4 |
| Flat, 2 | 1 | 806.097 | 404.111 | 0.502 | 0.499–0.503 | 4/4 |
| Flat, 2 | 64 | 13.987 | 7.546 | 0.540 | 0.537–0.541 | 4/4 |
| Flat, 63 | 64 | 157.842 | 152.025 | 0.963 | 0.945–0.971 | 4/4 |
| Flat, 64 | 64 | 159.232 | 153.624 | 0.965 | 0.949–0.972 | 4/4 |
| Paged, 65 | 64 | 164.540 | 164.685 | 1.001 | 0.992–1.006 | 2/4 |
| Legacy flat, 65 | 64 | 164.203 | 160.037 | 0.976 | 0.960–0.980 | 4/4 |
| Legacy flat, 256 | 64 | 610.532 | 605.779 | 0.994 | 0.981–0.997 | 4/4 |
| Legacy flat, 257 | 64 | 617.447 | 610.987 | 0.991 | 0.975–0.997 | 4/4 |
| Legacy flat, 320 | 64 | 762.923 | 757.221 | 0.993 | 0.980–1.000 | 3/4 |
| Legacy flat, 321 | 64 | 767.153 | 762.249 | 0.994 | 0.983–1.003 | 3/4 |
| Bare, 16,384 B | 1 | 404.840 | 271.173 | 0.669 | 0.666–0.677 | 4/4 |
| Bare, 16,384 B | 64 | 8.287 | 6.233 | 0.752 | 0.745–0.754 | 4/4 |
| Bare, 16,385 B | 1 | 674.681 | 538.390 | 0.797 | 0.792–0.804 | 4/4 |
| Bare, 16,385 B | 64 | 12.822 | 10.692 | 0.834 | 0.829–0.837 | 4/4 |

## Backends without added latency

Each row summarizes 16 distinct cases, with equal weight per case.
The range spans the 16 median paired ratios.

| Backend | Readers | Faster cases | Median ratio | Range |
| --- | ---: | ---: | ---: | ---: |
| `memory-loose` | 1 | 14/16 | 0.988 | 0.746–1.002 |
| `memory-loose` | 64 | 13/16 | 0.985 | 0.751–1.007 |
| `local-packed` | 1 | 16/16 | 0.859 | 0.315–0.998 |
| `local-packed` | 64 | 11/16 | 0.919 | 0.442–1.005 |

Without added latency, the paged control with 64 readers was slower in
all four pairs on both backends. The median paired increase was 0.4% on
`memory-loose` and 0.5% on `local-packed`. Sequential results were mixed.

The table below isolates that control. Each time is the median of four
runs. The ratio uses paired times, so its direction can differ from
the comparison of the two separate medians.

| Backend | Readers | Upstream ms | PR ms | Ratio | Range | Faster |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `memory-loose` | 1 | 15.341 | 15.254 | 1.002 | 0.976–1.017 | 2/4 |
| `memory-loose` | 64 | 14.344 | 14.396 | 1.004 | 1.001–1.011 | 0/4 |
| `local-packed` | 1 | 41.012 | 40.930 | 0.998 | 0.994–1.040 | 2/4 |
| `local-packed` | 64 | 18.492 | 18.631 | 1.005 | 1.000–1.014 | 0/4 |

## Method and reproduction

Upstream was `39db612a` with the PR's benchmark file and its Cargo
registration. The PR build used the complete `crates/casita` tree
`754018401878`. [Build metadata and request counts](build.json) record
the input and executable hashes, CPU placement and UTC timestamps.
[Paired measurements](paired.json) contain the four medians per build
for all 82 cases, in pair order.

We ran four concurrent pairs on a shared AMD EPYC 9454P, Linux x86-64,
Rust 1.96.0, with local temporary files on ZFS. Each pair ran its two
builds sequentially on the same four physical cores. Pairs 1 and 3 ran
upstream first, 2 and 4 ran the PR first. Each case used ten samples
with one second each for warm-up and target measurement. Slow cases
ran longer to collect all ten samples. Smoke checks and other tests
ran concurrently on cores outside the timing sets. Fixture creation
and output comparisons were outside the timer. Authentication was
inside it.

Use separate source directories for upstream and the PR. Set `PR` to
the absolute path of the PR directory. In the upstream directory,
copy the shared harness and registration.

```sh
cp "$PR/crates/casita/Cargo.toml" crates/casita/
cp "$PR/crates/casita/benches/verified_manifest_reads.rs" crates/casita/benches/
```

In each directory, use the [same lockfile](Cargo.lock.gz) and a separate
Cargo target directory. Set `CORES` to the CPU range for the pair.
Set `RUN` to a fresh absolute output directory for each build and pair.

```sh
gzip -dc "$PR/benchmarks/reports/2026-12-17-verified-manifest-requests/Cargo.lock.gz" > Cargo.lock
cargo bench --locked -p casita --features native,experimental --bench verified_manifest_reads -- --test
CRITERION_HOME="$RUN" taskset -c "$CORES" cargo bench --locked -p casita --features native,experimental --bench verified_manifest_reads -- --noplot
```
