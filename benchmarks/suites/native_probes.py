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
    "catalog-maintenance": "blob::pack::benchmarks::benchmark_catalog_reclaim_marker_probe",
    "catalog-durability": "blob::pack::benchmarks::benchmark_local_catalog_durable_publication",
    "logical-state": "metadata::s3wal_shard::tests::benchmark_logical_state_shards_scale",
    "s3wal-commit-preparation": "metadata::s3wal::commit_benchmarks::benchmark_commit_preparation",
    "raw-blob-closures": "repository::closure_benchmarks::benchmark_raw_blob_closures",
    "s3wal-checkpoint-memory": "metadata::s3wal::experiments::benchmark_checkpoint_memory",
    "s3wal-checkpoint-replay": "metadata::s3wal::experiments::benchmark_checkpoint_replay",
    "s3wal-checkpoint-traversal": "metadata::s3wal::experiments::benchmark_checkpoint_traversal",
    "s3wal-publication-checkpoints": "repository::s3wal_publication_benchmark::benchmark_s3wal_publication_checkpoints",
    "concurrent-publication": "repository::closure_benchmarks::benchmark_concurrent_publication",
}

# Batch sizes of the raw-blob-closures probe (BATCHES in closure_benchmarks.rs).
# Its --blobs must cover the largest, or that batch would run short.
RAW_BLOB_BATCHES = (512, 1024, 4096)

# Batch sizes of the s3wal-publication-checkpoints probe's single-batch
# checkpoints (benchmark_s3wal_publication_checkpoints): both sides of a block.
S3WAL_CHECKPOINT_BATCHES = (511, 512, 513)

# Records the s3wal-publication-checkpoints probe publishes, republishes and
# roots after each corpus checkpoint; a corpus must hold one blob per directory.
S3WAL_CORPUS_BATCH = 512

# Probes outside the default suites of their name prefix.
SUITES = {"deletion-ordering": "collection-and-fsck"}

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
S3WAL_MEMORY_BUDGETS = (16,)

def checkpoint_order_cases():
    for shards in (3, 4):
        for count in ((48,) if shards == 3 else (48, *S3WAL_WIDE_PARENTS)):
            suffix = "" if count == 48 else f"_{count}_parents"
            for order in ("ordered", "interleaved"):
                for phase in ("walk", "compare"):
                    yield f"{phase}_{order}_{shards}_shards{suffix}", shards, count, order, phase

def check_memory_case(metrics, case, minimum_reads=1):
    records = metrics.get(case + "_peak_records", -1)
    links = metrics.get(case + "_peak_links", -1)
    if (not checkpoint_metrics_complete(metrics, case) or
            metrics[case + "_shard_reads"] < minimum_reads or
            not 0 <= records <= links <= records * 64):
        raise common.BenchmarkError(f"invalid s3wal checkpoint memory case: {case}")

def validate_checkpoint_memory(metrics):
    if (metrics.get("memory_validated") != 1 or
            metrics.get("largest_shard_bytes", 0) <= 8 * 1024**2 or
            metrics.get("parent_bytes", 0) <= 64 * 1024**2 or
            not 0 < metrics.get("parents_3_shards_bytes", 0) < 16 * 1024**2 < metrics.get("parents_4_shards_bytes", 0)):
        raise common.BenchmarkError("incomplete s3wal checkpoint memory fixture")
    for case, shards, count, order, phase in checkpoint_order_cases():
        distinct = shards + (phase == "walk")
        check_memory_case(metrics, case, distinct)
        if metrics[case + "_shard_gets"] < distinct or not metrics[case + "_peak_records"]:
            raise common.BenchmarkError(f"invalid s3wal checkpoint order case: {case}")
    for links in (1, 64):
        for phase in ("walk", "retain"):
            for budget in S3WAL_MEMORY_BUDGETS:
                case = f"{phase}_{links}_links_{budget}_mib"
                check_memory_case(metrics, case, 16)
                if not metrics[case + "_peak_records"]:
                    raise common.BenchmarkError(f"invalid s3wal checkpoint memory case: {case}")
        for phase in ("record", "replay"):
            for count in S3WAL_CHECKPOINT_BATCHES:
                check_memory_case(metrics, f"{phase}_{count}_links_{links}")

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
                        metrics[case + "_shard_gets"] or metrics[case + "_shard_reads"] < commits):
                    raise common.BenchmarkError(f"invalid s3wal replay case: {case}")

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
    parser.add_argument("--checkpoint-corpora", type=checkpoint_corpora, default=(512, 8080, 8081, 8192, 131072),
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
                cases = [f"walk_{width}_links_1" for width in (511, 512, 513, 8192)]
                cases.append("walk_513_links_64")
                cases += [f"witness_{count}_links_{links}" for count in S3WAL_CHECKPOINT_BATCHES
                          for links in (1, 64)]
                cases += [f"retain_{count}" for count in (1023, 1024, 1025, 2047, 2048, 2049)]
                if metrics.get("traversal_validated") != 1 or any(
                        not checkpoint_metrics_complete(metrics, case) or metrics[case + "_shard_reads"] < 1
                        for case in cases):
                    raise common.BenchmarkError("incomplete s3wal traversal probe")
            if args.probe == "s3wal-publication-checkpoints":
                cases = [(f"b{batch}", ("before", "after")) for batch in S3WAL_CHECKPOINT_BATCHES]
                cases += [(f"c{corpus}", ("after", "republish", "rooting"))
                          for corpus in args.checkpoint_corpora]
                for case, phases in cases:
                    for temperature in ("warm", "reopened"):
                        prefix = f"s3wal_{case}_{temperature}"
                        if (metrics.get(prefix + "_validated") != 1 or
                                prefix + "_checkpoint_commits" not in metrics or
                                metrics.get(prefix + "_checkpoint_shards", 0) < 1 or
                                metrics.get(prefix + "_checkpoint_blocks", 0) < 1 or
                                any(not checkpoint_metrics_complete(metrics, f"{prefix}_{phase}") or
                                    metrics.get(f"{prefix}_{phase}_shard_puts") != 0 for phase in phases)):
                            raise common.BenchmarkError(f"missing or invalid checkpoint case: {prefix}")
                if 8080 in args.checkpoint_corpora and 8081 in args.checkpoint_corpora:
                    for temperature in ("warm", "reopened"):
                        if (metrics[f"s3wal_c8080_{temperature}_checkpoint_commits"] != 1 or
                                metrics[f"s3wal_c8081_{temperature}_checkpoint_commits"] != 0):
                            raise common.BenchmarkError("s3wal corpus pair no longer straddles the delta limit")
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
