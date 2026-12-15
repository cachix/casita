# Retention set publication

These are Criterion medians for a warm repository on an AMD Ryzen 7 7840S,
Linux x86_64, Rust 1.96.0, with local storage on encrypted Btrfs. The machine
was shared. Each case used ten samples. [Full data](medians.csv) includes
the 95% confidence intervals for each median in microseconds.

## Local publication in milliseconds

| Members | Manual v1 | One replacement | Unchanged | Reuse a group |
| ---: | ---: | ---: | ---: | ---: |
| 32 | 40.3 | 33.9 | 14.4 | 32.8 |
| 256 | 55.1 | 54.9 | 40.6 | 30.9 |
| 1,024 | 61.5 | 62.9 | 35.2 | 31.1 |
| 4,096 | 125.4 | 130.7 | 60.2 | 34.0 |

These measurements used commit `79f1cdb7`, before the publication wrapper
was inlined into the benchmark. Both flat replacement paths used the same
build and v1 encoding. The manual path starts from a sorted slice and the
helper starts from a `BTreeSet<ObjectKey>`. Replacing just one member
still encodes all 4,096 blob keys in a 286,753-byte manifest. Even an
unchanged publication has to encode the set and protect its direct links.

When all but one member stay fixed, publishing the stable group once
reduces subsequent manifests to two links (175 bytes). At 4,096 members
the in-memory median fell from 15.46 ms to 84 µs. This excludes building
the group. Changing a member inside it would require rebuilding that group.

The [fixture](../../README.md#retention-sets) times session acquisition,
staging and publication. Input construction, verification of the benchmark
results, draining leases and collection happen outside the timer. Existing
blobs are present. Cold graph traversal and remote storage were unmeasured.

## Boundary checks

In the full run local replacements jumped from 55 ms at 256 members to
316 ms at 257. Repeating in reverse order gave 135 ms and 144 ms, with
in-memory medians of 843 and 833 µs. The large jump did not repeat.
The 935 and 936 member cases straddle 64 KiB. Local medians were 74 and
64 ms in the full run, then 140 and 66 ms in reverse. The magnitude of
the difference varied considerably. Treat these numbers as observations
on a shared machine and avoid choosing a cutoff from them.

## Reproduction

Run from the repository root with a fresh Criterion output directory.

```sh
cargo bench --no-default-features --features native,experimental --bench retention_set -- --noplot
for n in 936 935 257 256 255; do
  CRITERION_HOME="$PWD/target/retention-recheck" cargo bench \
    --no-default-features --features native,experimental --bench retention_set \
    -- --noplot "^(retention_set/(memory|local)-replace/$n)$"
done
```

The CSV uses the median point estimate and confidence bounds from each
`new/estimates.json` in `target/criterion` and `target/retention-recheck`,
converted from nanoseconds to microseconds.
