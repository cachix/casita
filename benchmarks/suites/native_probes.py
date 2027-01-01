"""Discoverable, fresh-process state and catalog maintenance probes."""
from __future__ import annotations
import argparse
import json
import os
import pathlib
import re
import tempfile
from benchmarks.suites import repository as common
from benchmarks.suites.pack.catalog import build_probe_binary

PROBES = {
    "catalog-synchronization": "blob::pack::catalog_sync_tests::benchmark_catalog_synchronization",
    "state-publication": "metadata::benchmarks::benchmark_state_publication",
    "metadata-durability": "metadata::benchmarks::benchmark_metadata_commit_durability",
    "deletion-ordering": "repository::collection_benchmark::benchmark_collection_deletion_ordering",
    "root-eviction": "repository::collection_benchmark::benchmark_root_eviction",
    "build-cache-batches": "repository::build_cache_benchmark::benchmark_build_cache_batches",
    "build-cache-retention": "repository::build_cache_benchmark::benchmark_build_cache_retention",
    "build-cache-vacuum": "repository::build_cache_benchmark::benchmark_build_cache_vacuum",
    "catalog-maintenance": "blob::pack::benchmarks::benchmark_catalog_reclaim_marker_probe",
    "catalog-durability": "blob::pack::benchmarks::benchmark_local_catalog_durable_publication",
    "logical-state": "metadata::s3wal_shard::tests::benchmark_logical_state_shards_scale",
    "s3wal-commit-preparation": "metadata::s3wal::commit_benchmarks::benchmark_commit_preparation",
    "raw-blob-closures": "repository::closure_benchmarks::benchmark_raw_blob_closures",
    "s3wal-checkpoint-memory": "metadata::s3wal::experiments::benchmark_checkpoint_memory",
    "s3wal-checkpoint-replay": "metadata::s3wal::experiments::benchmark_checkpoint_replay",
    "s3wal-checkpoint-traversal": "metadata::s3wal::experiments::benchmark_checkpoint_traversal",
    "s3wal-staging": "metadata::s3wal::tests::staging::benchmark_staging_admission",
    "s3wal-recovered-append": "metadata::s3wal::tests::recovery::benchmark_recovered_append",
    "s3wal-publication-checkpoints": "repository::s3wal_publication_benchmark::benchmark_s3wal_publication_checkpoints",
    "concurrent-publication": "repository::closure_benchmarks::benchmark_concurrent_publication",
}

# Batch sizes of the raw-blob-closures probe (BATCHES in closure_benchmarks.rs).
# Its --blobs must cover the largest, or that batch would run short.
RAW_BLOB_BATCHES = (512, 1024, 4096)

# For a 202-name cache, check the number of vacuums and the number of
# names released past simulated recovery, just below and at 80% usage.
EVICTION_RECOVERY = {
    (79, 1): (1, 0), (80, 1): (1, 0),
    (79, 2): (2, 1), (80, 2): (2, 5),
    (79, 8): (4, 7), (80, 8): (3, 23),
    (79, 32): (6, 31), (80, 32): (4, 95),
    (79, 202): (8, 0), (80, 202): (5, 0),
}

# Batch sizes of the s3wal-publication-checkpoints probe's single-batch
# checkpoints (benchmark_s3wal_publication_checkpoints): both sides of a block.
S3WAL_CHECKPOINT_BATCHES = (511, 512, 513)

# Records the s3wal-publication-checkpoints probe publishes, republishes and
# roots after each corpus checkpoint; a corpus must hold one blob per directory.
S3WAL_CORPUS_BATCH = 512

# Distinct shards touched by the fixed 512-object publication in each corpus.
S3WAL_CORPUS_SHARDS = {512: 1, 8080: 1, 8081: 1, 8192: 1, 131072: 7}

# Probes outside the default suites of their name prefix.
SUITES = {
    "deletion-ordering": "collection-and-fsck",
    "root-eviction": "collection-and-fsck",
    "build-cache-batches": "collection-and-fsck",
    "build-cache-retention": "collection-and-fsck",
    "build-cache-vacuum": "collection-and-fsck",
}

def checkpoint_corpora(value):
    try:
        corpora = tuple(int(corpus) for corpus in value.split(","))
    except ValueError:
        raise argparse.ArgumentTypeError("expected comma-separated object counts") from None
    if not corpora or min(corpora) < S3WAL_CORPUS_BATCH or len(set(corpora)) != len(corpora):
        raise argparse.ArgumentTypeError(f"expected distinct object counts of at least {S3WAL_CORPUS_BATCH}")
    return corpora

def checkpoint_metrics_complete(metrics, case):
    reads = metrics.get(case + "_shard_reads", -1)
    gets = metrics.get(case + "_shard_gets", -1)
    return case + "_nanos" in metrics and 0 <= gets <= reads

S3WAL_WIDE_PARENTS = (511, 512, 513, 1024, 1025)
WALK_PEAKS = {8: 64, 16: 96, 32: 224, 64: 448}
RETAIN_LONG_PEAKS = {8: 840, 16: 900, 32: 840, 64: 840}

def checkpoint_order_cases():
    for shards in (3, 4):
        for count in ((48,) if shards == 3 else (48, *S3WAL_WIDE_PARENTS)):
            suffix = "" if count == 48 else f"_{count}_parents"
            for order in ("ordered", "interleaved"):
                for phase in ("walk", "compare"):
                    yield f"{phase}_{order}_{shards}_shards{suffix}", shards, count, order, phase

def checkpoint_order_counts(shards, count, order, phase):
    # Each group fits three parent shards. A walk also looks up the shared
    # leaves once. Comparison keeps fixed 512-key windows even on ordered input.
    leaf = int(phase == "walk")
    if count == 48:
        return shards + leaf, shards + leaf, 48 if shards == 3 else 36
    if order == "interleaved":
        windows, tail = divmod(count, 512)
        reads = windows * 4 + min(tail, 4) + leaf
        return reads, reads, 384
    # At 513 the first three shards hold 129 + 128 + 128 parents.
    # At 1,025 the first two windows both end inside a shard.
    peaks = {511: 384, 512: 384, 513: 385, 1024: 512, 1025: 512}
    splits = 2 if count == 1025 else int(count == 513 and phase == "compare")
    return 4 + leaf + splits, 4 + leaf, peaks[count]

def check_checkpoint_reads(metrics, case, reads, gets):
    if (not checkpoint_metrics_complete(metrics, case) or
            metrics[case + "_shard_reads"] != reads or metrics[case + "_shard_gets"] != gets):
        raise common.BenchmarkError(f"expected {reads} s3wal reads and {gets} GETs for {case}")

def check_memory_case(metrics, case, reads, gets, records, links):
    check_checkpoint_reads(metrics, case, reads, gets)
    if (metrics.get(case + "_peak_records") != records or
            metrics.get(case + "_peak_links") != records * links):
        raise common.BenchmarkError(f"invalid s3wal checkpoint memory case: {case}")

def check_publication_case(metrics, prefix, phases):
    if (metrics.get(prefix + "_validated") != 1 or
            prefix + "_checkpoint_commits" not in metrics or
            metrics.get(prefix + "_checkpoint_shards", 0) < 1 or
            metrics.get(prefix + "_checkpoint_blocks", 0) < 1 or
            any(not checkpoint_metrics_complete(metrics, f"{prefix}_{phase}") or
                metrics.get(f"{prefix}_{phase}_shard_puts") != 0 for phase in phases)):
        raise common.BenchmarkError(f"missing or invalid checkpoint case: {prefix}")


def validate_staging(metrics):
    for prior in (0, 1, 8, 9):
        prefix = f"staging_{prior}"
        gets = metrics.get(f"{prefix}_gets")
        puts = metrics.get(f"{prefix}_puts")
        shards = metrics.get(f"{prefix}_shards", -1)
        # RustFS returns a version with each PUT. All sessions after the
        # first share a client and ledger with a confirmed write.
        expected_gets = int(prior == 0)
        if gets != expected_gets or puts != 1:
            raise common.BenchmarkError(
                f"expected {expected_gets} pin GETs and one PUT for {prefix}, got {gets} and {puts}")
        if shards < 0 or (shards > 0) != (prior == 9):
            raise common.BenchmarkError(f"unexpected shard count for {prefix}: {shards}")


def validate_recovered_append(metrics):
    for prior, replace in ((0, 0), (0, 1), (7, 1), (8, 1)):
        phase = f"recovered_{prior}_{replace}"
        for key in ("generations", "fragments", "manifests", "conflicts"):
            expected = 1 if key == "conflicts" else 1 + replace
            if metrics.get(f"{phase}_{key}") != expected:
                raise common.BenchmarkError(f"expected {expected} {key} for {phase}")


def validate_checkpoint_memory(metrics):
    if (metrics.get("memory_validated") != 1 or
            metrics.get("largest_shard_bytes", 0) <= 8 * 1024**2 or
            metrics.get("parent_bytes", 0) <= 64 * 1024**2 or
            not 0 < metrics.get("parents_3_shards_bytes", 0) < 16 * 1024**2 < metrics.get("parents_4_shards_bytes", 0)):
        raise common.BenchmarkError("incomplete s3wal checkpoint memory fixture")
    for case, shards, count, order, phase in checkpoint_order_cases():
        reads, gets, records = checkpoint_order_counts(shards, count, order, phase)
        check_memory_case(metrics, case, reads, gets, records, 64)
    for links in (1, 64):
        for budget, walk_peak in WALK_PEAKS.items():
            retain_peak = 960 if links == 1 else RETAIN_LONG_PEAKS[budget]
            check_memory_case(metrics, f"walk_{links}_links_{budget}_mib", 16, 0, walk_peak, links)
            check_memory_case(metrics, f"retain_{links}_links_{budget}_mib", 16, 0, retain_peak, links)
        for phase in ("record", "replay"):
            for count in S3WAL_CHECKPOINT_BATCHES:
                check_memory_case(metrics, f"{phase}_{count}_links_{links}", (count + 511) // 512, 0, 0, links)

def validate_checkpoint_publication(metrics, corpora):
    for temperature in ("warm", "reopened"):
        cold = temperature == "reopened"
        for batch in S3WAL_CHECKPOINT_BATCHES:
            prefix = f"s3wal_b{batch}_{temperature}"
            check_publication_case(metrics, prefix, ("before", "after"))
            check_checkpoint_reads(metrics, prefix + "_before", 0, 0)
            check_checkpoint_reads(metrics, prefix + "_after", 2 if batch == 513 else 1, int(cold))
        for corpus in corpora:
            prefix = f"s3wal_c{corpus}_{temperature}"
            check_publication_case(metrics, prefix, ("after", "republish", "rooting"))
            # Custom corpora can change the shard layout and cache residency.
            if corpus in S3WAL_CORPUS_SHARDS:
                shards = S3WAL_CORPUS_SHARDS[corpus]
                check_checkpoint_reads(metrics, prefix + "_after", shards, shards if cold else 0)
                check_checkpoint_reads(metrics, prefix + "_republish", shards, 0)
                # Rooting also includes repository verification, whose batching can vary.
                if metrics[prefix + "_rooting_shard_reads"] < 1 or metrics[prefix + "_rooting_shard_gets"]:
                    raise common.BenchmarkError(f"expected cached rooting reads for {prefix}")
        if 8080 in corpora and 8081 in corpora:
            if (metrics[f"s3wal_c8080_{temperature}_checkpoint_commits"] != 1 or
                    metrics[f"s3wal_c8081_{temperature}_checkpoint_commits"] != 0):
                raise common.BenchmarkError("s3wal corpus pair no longer straddles the delta limit")

def validate_checkpoint_replay(metrics):
    limit = 1024 * 1024
    if metrics.get("replay_validated") != 1:
        raise common.BenchmarkError("incomplete s3wal replay probe")
    for size in (limit - 1, limit):
        case = f"catalog_{size}"
        if not checkpoint_metrics_complete(metrics, case) or metrics.get(case + "_bytes") != size:
            raise common.BenchmarkError(f"invalid s3wal replay boundary: {case}")
    for count in S3WAL_CHECKPOINT_BATCHES:
        for links in (0, 8):
            for commits in (1, 8):
                case = f"objects_{count}_links_{links}_tail_{commits}"
                if (not checkpoint_metrics_complete(metrics, case) or
                        not 0 < metrics.get(case + "_bytes", 0) <= limit or
                        metrics[case + "_shard_gets"] or metrics[case + "_shard_reads"] != (2 if commits == 1 and count == 513 else commits)):
                    raise common.BenchmarkError(f"invalid s3wal replay case: {case}")

def validate_checkpoint_traversal(metrics):
    if metrics.get("traversal_validated") != 1:
        raise common.BenchmarkError("incomplete s3wal traversal probe")
    check_checkpoint_reads(metrics, "buffer_short", 2, 2)
    check_checkpoint_reads(metrics, "buffer_exact", 2, 1)
    # A walk reads the root and then one shard per 512-key window.
    for width in (*S3WAL_CHECKPOINT_BATCHES, 8192):
        check_checkpoint_reads(metrics, f"walk_{width}_links_1", 1 + (width + 511) // 512, 0)
    check_checkpoint_reads(metrics, "walk_513_links_64", 3, 0)
    for count in S3WAL_CHECKPOINT_BATCHES:
        for links in (1, 64):
            check_checkpoint_reads(metrics, f"witness_{count}_links_{links}", (count + 511) // 512, 0)
    # At 2,048 retained objects a single dense scan replaces sparse 1,024-key pages.
    for count in (1023, 1024, 1025, 2047, 2048, 2049):
        check_checkpoint_reads(metrics, f"retain_{count}", 2 if 1024 < count < 2048 else 1, 0)

def build_cache_metrics(metrics, iterations, *, batches=False):
    """Require both cases and all measured phases at each cache size."""
    metrics = {key: value for key, value in metrics.items() if key.startswith("cache_")}
    expected = {"cache_iterations"}
    for count in (1024, 4096):
        for scope in (("doubling", "paired") if batches else ("snapshot", "selected")):
            passes = count // 256 + (5 if scope == "paired" else 8)
            for iteration in range(iterations):
                prefix = f"cache_{count}_{scope}_i{iteration}_"
                expected.update(prefix + key for key in ("publication_nanos", "eviction_nanos",
                                "vacuums", "retained_objects", "checkout_nanos", "cleanup_nanos"))
                if (metrics.get(prefix + "vacuums") != passes
                        or metrics.get(prefix + "retained_objects") != (count if scope == "snapshot" else 64)):
                    raise common.BenchmarkError("build cache full matrix requires exact vacuum and live object counts")
                if scope != "snapshot":
                    expected.add(prefix + "narrow_nanos")
    if not expected.issubset(metrics) or metrics.get("cache_iterations") != iterations:
        raise common.BenchmarkError("build cache probe did not complete its full matrix")
    return metrics

def batch_recovery(metrics, iterations):
    """Compare every possible recovery point using the measured vacuum boundaries."""
    result = {}
    for count in (1024, 4096):
        tail = [*range(255, count, 256), count]
        boundaries = {"doubling": [1, 3, 7, 15, 31, 63, 127, *tail],
                      "paired": [1, 7, 31, 127, *tail]}
        for iteration in range(iterations):
            checkpoints = {}
            for schedule, roots in boundaries.items():
                prefix = f"cache_{count}_{schedule}_i{iteration}_"
                expected = [f"{prefix}through_{n}_nanos" for n in roots]
                actual = {key for key in metrics if key.startswith(prefix + "through_")}
                if set(expected) != actual:
                    raise common.BenchmarkError("unexpected batch recovery boundaries")
                times = [metrics[key] for key in expected]
                if (any(t <= prev for prev, t in zip([0, *times], times))
                        or times[-1] != metrics[prefix + "eviction_nanos"]):
                    raise common.BenchmarkError("invalid batch recovery timing")
                checkpoints[schedule] = [
                    dict(released=n, vacuums=i, elapsed_nanos=t)
                    for i, (n, t) in enumerate(zip(roots, times), 1)]
            # Paired growth skips three checkpoints. Within each doubling
            # interval both schedules would stop at the same respective batch.
            intervals = []
            first = 1
            for doubling in checkpoints["doubling"]:
                last = doubling["released"]
                paired = next(p for p in checkpoints["paired"] if p["released"] >= last)
                intervals.append(dict(first_goal=first, last_goal=last,
                                      additional_roots=paired["released"] - last,
                                      doubling=doubling, paired=paired))
                first = last + 1
            result[f"cache_{count}_i{iteration}"] = intervals
    return result

def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--probe", choices=PROBES, default="state-publication")
    parser.add_argument("--probe-binary", type=pathlib.Path)
    parser.add_argument("--iterations", type=int, default=100)
    parser.add_argument("--writers", type=int, default=4)
    parser.add_argument("--entries", type=int, default=65536)
    parser.add_argument("--blobs", type=int, default=8192)
    parser.add_argument("--depth", type=int, default=64)
    parser.add_argument("--files", type=int, default=16)
    parser.add_argument("--checkpoint-corpora", type=checkpoint_corpora, default=tuple(S3WAL_CORPUS_SHARDS),
                        help="comma-separated object counts the s3wal-publication-checkpoints probe "
                             "checkpoints before a 512-object publication")
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--output", type=pathlib.Path, required=True)
    args = parser.parse_args(argv)
    if min(args.iterations, args.entries, args.blobs, args.depth, args.files, args.repetitions) < 1 or args.writers < 2:
        parser.error("positive counts and at least two writers are required")
    if args.probe == "raw-blob-closures" and args.blobs < max(RAW_BLOB_BATCHES):
        parser.error(f"--blobs must be at least {max(RAW_BLOB_BATCHES)} to fill every "
                     f"raw-blob-closures batch ({', '.join(map(str, RAW_BLOB_BATCHES))})")
    binary = (args.probe_binary or build_probe_binary()).resolve()
    env = {**os.environ, "CASITA_STATE_BENCH_ITERATIONS": str(args.iterations),
        "CASITA_STATE_BENCH_WRITERS": str(args.writers),
        "CASITA_METADATA_DURABILITY_BENCH_ITERATIONS": str(args.iterations),
        "CASITA_DELETION_ORDERING_BENCH_ITERATIONS": str(args.iterations),
        "CASITA_ROOT_EVICTION_BENCH_ITERATIONS": str(args.iterations),
        "CASITA_BUILD_CACHE_BENCH_ITERATIONS": str(args.iterations),
        "CASITA_CATALOG_MARKER_BENCH_ITERATIONS": str(args.iterations),
        "CASITA_CATALOG_DURABILITY_BENCH_ITERATIONS": str(args.iterations),
        "CASITA_LOGICAL_STATE_BENCH_ENTRIES": str(args.entries),
        "CASITA_RAW_BLOB_BENCH_BLOBS": str(args.blobs),
        "CASITA_PUBLICATION_BENCH_DEPTH": str(args.depth),
        "CASITA_PUBLICATION_BENCH_FILES": str(args.files),
        "CASITA_S3WAL_CHECKPOINT_CORPORA": ",".join(map(str, args.checkpoint_corpora))}
    samples = []
    with tempfile.TemporaryDirectory(prefix="casita-native-probes-") as temporary:
        root = pathlib.Path(temporary)
        environment = common.environment_metadata(root)
        for repetition in range(1, args.repetitions + 1):
            stdout, stderr = root / "stdout", root / "stderr"
            timing = common.measured_command(common.CommandSpec(
                [[str(binary), PROBES[args.probe], "--exact", "--ignored", "--nocapture"]], root, env), stdout, stderr)
            output = stdout.read_text()
            if "1 passed" not in output:
                raise common.BenchmarkError("probe did not execute exactly one passing test")
            metrics = {key: int(value) for key, value in re.findall(r"(?:^|\s)([a-z][a-z0-9_]+) (\d+)(?=\s|$)", output)}
            if not metrics:
                raise common.BenchmarkError("probe emitted no metrics")
            # The s3wal cases, where the tail limits live, need the s3 feature.
            if args.probe == "raw-blob-closures" and not any(key.startswith("s3wal_") for key in metrics):
                raise common.BenchmarkError("raw-blob-closures probe binary lacks the s3 feature: "
                                            "no s3wal case ran")
            if args.probe == "s3wal-checkpoint-memory":
                validate_checkpoint_memory(metrics)
            if args.probe == "s3wal-checkpoint-replay":
                validate_checkpoint_replay(metrics)
            if args.probe == "s3wal-checkpoint-traversal":
                validate_checkpoint_traversal(metrics)
            if args.probe == "s3wal-staging":
                validate_staging(metrics)
            if args.probe == "s3wal-recovered-append":
                validate_recovered_append(metrics)
            if args.probe == "s3wal-publication-checkpoints":
                validate_checkpoint_publication(metrics, args.checkpoint_corpora)
            if args.probe in {"build-cache-retention", "build-cache-vacuum", "build-cache-batches"}:
                metrics = build_cache_metrics(metrics, args.iterations, batches=args.probe == "build-cache-batches")
            if args.probe == "build-cache-batches":
                timing["recovery"] = batch_recovery(metrics, args.iterations)
            if args.probe == "build-cache-vacuum":
                from benchmarks.suites.build_cache_vacuum import parse_profiles
                timing["profiles"] = parse_profiles(output, metrics)
            if args.probe == "root-eviction":
                metrics = {key: value for key, value in metrics.items() if key.startswith("eviction_")}
                expected = {f"eviction_{count}_{metric}"
                            for count in (1, 2, 255, 256, 511, 512, 1022, 1023, 1024, 1025, 4096)
                            for metric in ("nanos", "publication_nanos", "vacuums")}
                expected.add("eviction_permanent_4096_nanos")
                for (used, goal), (passes, extra) in EVICTION_RECOVERY.items():
                    prefix = f"eviction_202_used{used}_goal{goal}_"
                    expected.update((prefix + "nanos", prefix + "publication_nanos"))
                    if (metrics.get(prefix + "vacuums") != passes
                            or metrics.get(prefix + "extra_roots") != extra):
                        raise common.BenchmarkError("root-eviction full matrix requires exact recovery counts")
                if not expected.issubset(metrics) or metrics.get("eviction_iterations") != args.iterations:
                    raise common.BenchmarkError("root-eviction probe did not complete its full matrix")
            samples.append({"status": "ok", "implementation": "casita", "operation": args.probe,
                "repetition": repetition, **timing, "metrics": metrics, "stdout": output})
    common.write_atomic(args.output, json.dumps({"schema_version": 1,
        "result_schema": "casita.native-probes.v1",
        "suite_id": SUITES.get(args.probe, "blob-backends" if args.probe.startswith("catalog-") else "state-and-publication"),
        "environment": environment,
        "configuration": vars(args) | {"probe_binary": str(binary), "output": str(args.output)},
        "samples": samples}, indent=2) + "\n")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
