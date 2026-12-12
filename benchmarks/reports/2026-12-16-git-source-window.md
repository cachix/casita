# Native Git import memory

We compared the 32 MiB source window and Git view cache removal
(`crates/casita` tree `379b2f694208`) with upstream `729209c9`. The table shows
median changes across six pairs with alternating run order. Ranges span
file counts and view concurrency levels (1 and 16). All 408 operation pairs
matched on roots, object counts and source bytes, including warm and delta imports.

| Import | Blobs | Peak RSS | Wall time | Pairs with lower RSS |
|---|---|---:|---:|---:|
| Initial view | 511–513 × 64 KiB | −31.5% to −27.4% | −10.4% to −4.3% | 36/36 |
| Incremental view | 511–513 × 64 KiB | −15.7% to −12.9% | −10.0% to −5.6% | 36/36 |
| Initial view | 2046–2049 × 64 KiB | −50.0% to −46.7% | −6.9% to −2.9% | 48/48 |
| Incremental view | 2046–2049 × 64 KiB | −26.0% to −23.4% | −10.1% to −3.3% | 48/48 |
| Initial view | 2 × 33 MiB | −34.6% to −34.0% | −9.9% to −8.2% | 12/12 |
| Incremental view | 2 × 33 MiB | −38.1% to −37.3% | −10.8% to −10.4% | 12/12 |
| Initial view | 2 × 129 MiB | −23.9% to −22.3% | −9.2% to −8.9% | 12/12 |
| Incremental view | 2 × 129 MiB | −31.9% | −11.2% to −10.4% | 12/12 |
| Closure probe | 31–33 × 1 MiB | −5.7% to −0.2% | +0.4% to +1.8% | 13/18 |
| Closure probe | 127–129 × 1 MiB | −20.3% to −17.5% | −0.8% to +2.9% | 18/18 |
| Closure probe | 2 × 33 MiB | −11.6% | +0.9% | 6/6 |
| Closure probe | 2 × 129 MiB | 0.0% | +0.2% | 3/6 |

View RSS covers the import CLI. Closure RSS covers the entire probe, including
fixture creation, all four imports and verification. Wall time covers only the
specified view import or the cold closure import.

The incremental views with 511–513 files isolate the view change. Each
fast-forward adds only 8.02–8.08 MiB of objects, so neither build reopens the
source. Selecting refs from headers and skipping the decoded-object cache
reduced peak RSS by 12.9–15.7% (8.57 MiB median saving across all 36 pairs).

At 33 closure blobs, peak RSS fell 3.3% and cold time rose 0.4%. The earlier
5.4% RSS increase did not reproduce. Those runs lacked phase traces, but
follow-up profiling points to variation in how much freed memory glibc
retained while staging the first two batches of 16 blobs.

In 18 pairs on the earlier code, peak RSS differences just before reopening
closely tracked the final differences (r = 0.95). Reopening for blob 33
reduced current RSS by about 30 MiB in every trace. On two CPU groups
(16 pairs per setting), setting `MALLOC_MMAP_THRESHOLD_=131072` reduced
median free space in glibc's heap after blob 32 from 95 to 8 MiB. The
standard deviation of process peaks fell from 7.85 to 3.73 MiB.

## Reproduce

The suites ran concurrently on a shared EPYC 9454P with fixtures on tmpfs.
Each process was pinned to six cores sharing an L3 cache. We split the
128 MiB view suite with `--counts 2046,2047` and `--counts 2048,2049`.
An upstream probe stalled after the cold import of two 129 MiB blobs.
We discarded that incomplete closure suite and repeated all six pairs.

Use Rust 1.96.0 in fresh checkouts of `729209c9` and the branch. Run this
in each checkout to use the same [lockfile](2026-12-15-catalog-synchronization/Cargo.lock.gz)
(SHA-256 prefix `d85f32718ed5`) and a separate target directory per build.
Upstream and branch SHA-256 prefixes were `9ad7aaab133b` and `d6b290c32c28`
for the CLI, `c71987a17d8e` and `8d23ad80e88e` for the closure probe.

```sh
gzip -dc benchmarks/reports/2026-12-15-catalog-synchronization/Cargo.lock.gz > Cargo.lock
CARGO_TARGET_DIR="$PWD/target" cargo test --locked --release -p casita \
  --features cli,git --test git_closure_import --no-run --message-format=json
```

Set `bins` to an absolute directory and save the reported executables
(`casita` for views and `git_closure_import` for closures) under `$bins/base`
and `$bins/pr`. Run the branch harness for each
`git-{closure,view}-source-window-{32,128,oversized-32,oversized-128}` suite
with the corresponding executables. For the 33-blob case and its controls, run

```sh
TMPDIR=/dev/shm taskset -c 36-41 python3 -m benchmarks.cli revisions \
  base=729209c9 pr=HEAD --suite git-closure-source-window-32 --repetitions 6 \
  --artifact="base=$bins/base/git_closure_import" \
  --artifact="pr=$bins/pr/git_closure_import" -- --profile standard
```
