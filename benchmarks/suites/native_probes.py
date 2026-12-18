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
    "s3wal-checkpoint-s3": "metadata::s3wal::tests::benchmark_checkpoint_s3",
    "s3wal-collection-dense": "metadata::s3wal::experiments::benchmark_dense_collection",
    "s3wal-collection-sparse": "metadata::s3wal::experiments::benchmark_sparse_collection",
    "s3wal-publication-isolated": "repository::s3wal_publication_benchmark::benchmark_s3wal_publication_isolated",
    "s3wal-checkpoint-traversal": "metadata::s3wal::experiments::benchmark_checkpoint_traversal",
    "s3wal-publication-checkpoints": "repository::s3wal_publication_benchmark::benchmark_s3wal_publication_checkpoints",
    "rooting-verification": "repository::rooting_benchmark::benchmark_rooting_verification",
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

# Distinct shards touched by the fixed 512-object publication in each corpus.
S3WAL_CORPUS_SHARDS = {512: 1, 8080: 1, 8081: 1, 8192: 1, 131072: 7}

# Case groups of the rooting-verification probe, in run order (GROUPS in
# crates/casita/src/repository/rooting_benchmark.rs).
ROOTING_GROUPS = ("counts", "links", "nested", "fanout", "overlap", "witnessed", "reopened", "large", "wide", "spill", "limit", "sqlite")

# Root counts on both sides of one and two 256-object traversal frontiers and
# of one 512-key s3wal lookup batch.
ROOTING_COUNTS = (1, 255, 256, 257, 511, 512, 513)

# Root counts and directory widths of the wide group: about one 512-key s3wal
# lookup batch of links in one directory, and about 4,096 links in one
# directory or split over two (BATCH_LINKS and WIDE_LINKS in
# rooting_benchmark.rs).
ROOTING_WIDE = ((1, 512), (1, 513), (1, 4096), (1, 4097), (2, 2048), (2, 2049))

# Probes outside the default suites of their name prefix.
SUITES = {"deletion-ordering": "collection-and-fsck"}

def rooting_case(roots, children, links, *, backend="s3wal_warm", witness="unwitnessed", corpus=None, spill=None,
                 traversal=None):
    """The probe's name for one case, as `Case::name` in rooting_benchmark.rs builds it."""
    corpus = corpus or max(8192, roots * links)
    name = f"rooting_{backend}_r{roots}_{children}_l{links}_{witness}_c{corpus}"
    name += f"_spill{spill}" if spill is not None else ""
    return name + (f"_traversal{traversal}" if traversal is not None else "")

def rooting_case_valid(metrics, case):
    if metrics.get(case + "_validated") != 1:
        return False
    if "_nested_" in case:
        records = metrics.get(case + "_peak_records", 0)
        links = metrics.get(case + "_peak_links", 0)
        max_records, max_links = ROOTING_PEAK_LIMITS[case]
        if not (0 < records <= max_records and records <= links <= max_links):
            return False
    elif case + "_nanos" not in metrics:
        return False
    if case.startswith("rooting_sqlite_"):
        return True
    reads = metrics.get(case + "_shard_reads", 0)
    gets = metrics.get(case + "_shard_gets", -1)
    if not 0 <= gets <= reads or not reads:
        return False
    shards = metrics.get(case + "_checkpoint_shards", 0)
    return (metrics.get(case + "_shard_puts") == 0 and
            case + "_checkpoint_commits" in metrics and shards >= 1 and
            metrics.get(case + "_checkpoint_blocks", 0) >= shards and
            # A reopened handle starts with a cold shard cache.
            ("_reopened_" in case) == (gets > 0) and
            # The large corpus exists to spread directories over several shards.
            ("_c131072" not in case or shards >= 2))

def rooting_cases(group):
    """Case names of one rooting-verification group, mirroring `cases` in rooting_benchmark.rs."""
    if group == "counts":
        return [rooting_case(roots, children, 1) for roots in ROOTING_COUNTS for children in ("independent", "shared")]
    if group == "links":
        return [rooting_case(roots, children, 64) for roots in (256, 512) for children in ("independent", "shared")]
    if group == "fanout":
        return [rooting_case(1, children, 128, corpus=corpus, spill=spill)
                for children, corpus in (("nested", 128), ("nested_independent", 16384))
                for spill in (1024, None)]
    if group == "nested":
        return ([rooting_case(1, "nested", links, corpus=4) for links in (255, 256, 257, 4095, 4096, 4097)] +
                [rooting_case(1, "nested", 256, corpus=4, spill=cost) for cost in (1279, 1280, 1281)] +
                [rooting_case(6, "nested", 2048, corpus=4)])
    if group == "overlap":
        return ([rooting_case(roots, children, 64, backend=backend, corpus=roots * 64)
                 for children in ("independent", "common1", "common32", "common63", "shared", "sliding")
                 for roots in (64, 128)
                 for backend in ("s3wal_warm", "sqlite")] +
                [rooting_case(roots, children, 64, corpus=roots * 64)
                 for roots in (63, 65, 127, 129) for children in ("independent", "common63", "shared")])
    if group == "witnessed":
        return [rooting_case(roots, "independent", links, witness="witnessed") for roots, links in ((1, 1), (512, 1), (512, 64))]
    if group == "reopened":
        return [rooting_case(512, "independent", links, backend="s3wal_reopened") for links in (1, 64)]
    if group == "large":
        return [rooting_case(512, "independent", 1, backend=f"s3wal_{handle}", corpus=131072) for handle in ("warm", "reopened")]
    if group == "wide":
        return [rooting_case(roots, "independent", links) for roots, links in ROOTING_WIDE]
    if group == "spill":
        return ([rooting_case(512, "independent", 1, spill=spill) for spill in (64, 511, 512, 1024, 1025)] +
                [rooting_case(4, "independent", 64, spill=spill) for spill in (259, 260, 261)] +
                [rooting_case(4, "shared", 64, spill=spill) for spill in (31, 32, 33)])
    if group == "limit":
        return [rooting_case(512, "independent", 1, traversal=traversal) for traversal in (1023, 1024)]
    if group == "sqlite":
        return [rooting_case(512, "independent", links, backend="sqlite") for links in (1, 64)]
    raise ValueError(group)

# Exact logical reads and storage GETs for deterministic checkpoint layouts.
ROOTING_READS = {
    **{rooting_case(roots, children, 1): (reads, 0)
       for roots, reads in ((1, 3), (255, 3), (256, 3), (257, 5), (511, 5), (512, 5), (513, 8))
       for children in ("independent", "shared")},
    **{rooting_case(roots, "independent", links): (reads, 0)
       for (roots, links), reads in zip(ROOTING_WIDE, (3, 4, 10, 13, 10, 12), strict=True)},
    **{rooting_case(roots, "independent", links, witness="witnessed"): (reads, 0)
       for roots, links, reads in ((1, 1, 2), (512, 1, 3), (512, 64, 3))},
    **{rooting_case(512, "independent", 1, spill=budget): (reads, 0)
       for budget, reads in ((64, 7), (511, 6), (512, 5), (1024, 5), (1025, 5))},
    **{rooting_case(4, "independent", 64, spill=budget): (3, 0) for budget in (259, 260, 261)},
    **{rooting_case(4, "shared", 64, spill=budget): (4, 0) for budget in (31, 32, 33)},
    **{rooting_case(1, "nested", width, corpus=4): (reads, 0)
       for width, reads in ((255, 4), (256, 4), (257, 5), (4095, 33), (4096, 34), (4097, 39))},
    **{rooting_case(1, "nested", 256, corpus=4, spill=budget): (reads, 0)
       for budget, reads in ((1279, 5), (1280, 4), (1281, 4))},
    # Each group covers up to 64 distinct lists of 64 links. Shared keys
    # occupy one lookup slot and can be carried into the next group.
    **{rooting_case(roots, children, 64, corpus=roots * 64): (reads, 0)
       for roots, independent, common in ((63, 10, 3), (65, 11, 4), (127, 18, 4), (129, 19, 5))
       for children, reads in (("independent", independent), ("common63", common), ("shared", 3))},
    **{rooting_case(64, children, 64, corpus=4096): (reads, 0)
       for children, reads in (("independent", 10), ("common1", 10), ("common32", 7),
                               ("common63", 3), ("shared", 3), ("sliding", 3))},
    **{rooting_case(128, children, 64): (reads, 0)
       for children, reads in (("independent", 18), ("common1", 18), ("common32", 11),
                               ("common63", 4), ("shared", 3), ("sliding", 4))},
    rooting_case(1, "nested", 128, corpus=128, spill=1024): (5, 0),
    rooting_case(1, "nested", 128, corpus=128): (4, 0),
    rooting_case(1, "nested_independent", 128, corpus=16384, spill=1024): (96, 0),
    rooting_case(1, "nested_independent", 128, corpus=16384): (35, 0),
    rooting_case(6, "nested", 2048, corpus=4): (98, 0),
    rooting_case(256, "independent", 64): (34, 0),
    rooting_case(256, "shared", 64): (3, 0),
    rooting_case(512, "independent", 1, backend="s3wal_reopened"): (5, 1),
    rooting_case(512, "independent", 64, backend="s3wal_reopened"): (68, 3),
    rooting_case(512, "independent", 1, traversal=1023): (9, 0),
    rooting_case(512, "independent", 1, traversal=1024): (5, 0),
    rooting_case(512, "independent", 64): (68, 0),
    rooting_case(512, "shared", 64): (5, 0),
    rooting_case(512, "independent", 1, corpus=131072): (17, 0),
    rooting_case(512, "independent", 1, corpus=131072, backend="s3wal_reopened"): (17, 8),
}

# Upper bounds on live nonempty link arrays and their combined link counts.
# A wide directory retains its leading slice while reading the next one.
ROOTING_PEAK_LIMITS = {
    **{rooting_case(1, "nested", width, corpus=4): (width + 1, width * 5)
       for width in (255, 256, 257, 4095, 4096)},
    **{rooting_case(1, "nested", 256, corpus=4, spill=budget): (257, 1280)
       for budget in (1279, 1280, 1281)},
    rooting_case(1, "nested", 4097, corpus=4): (4099, 20489),
    rooting_case(6, "nested", 2048, corpus=4): (12290, 53248),
    **{case: (129, 16512) for case in rooting_cases("fanout")},
}

def rooting_groups(value):
    groups = tuple(value.split(","))
    if not groups or len(set(groups)) != len(groups) or any(group not in ROOTING_GROUPS for group in groups):
        raise argparse.ArgumentTypeError(f"expected distinct groups among {', '.join(ROOTING_GROUPS)}")
    return groups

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
        # Alternate direction when the last shard is still resident.
        hits = max(0, windows - 1) + int(windows == 2 and tail != 0)
        return reads, reads - hits, 384
    # At 513 the first three shards hold 129 + 128 + 128 parents.
    # At 1,025 the first two windows both end inside a shard.
    peaks = {511: 384, 512: 384, 513: 385, 1024: 512, 1025: 512}
    splits = 2 if count == 1025 else int(count == 513 and phase == "compare")
    return 4 + leaf + splits, 4 + leaf, peaks[count]

def check_checkpoint_reads(metrics, case, reads, gets):
    if not checkpoint_metrics_complete(metrics, case):
        raise common.BenchmarkError(f"expected {reads} s3wal reads and {gets} GETs for {case}")
    check_shard_counts(metrics, case, reads, gets)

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

def check_shard_counts(metrics, case, reads, gets):
    if metrics.get(case + "_shard_reads") != reads or metrics.get(case + "_shard_gets") != gets:
        raise common.BenchmarkError(f"expected {reads} s3wal reads and {gets} GETs for {case}")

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
        for iteration in range(2):
            for projection in ("bits", "checked"):
                check_memory_case(metrics, f"projection_{links}_{iteration}_{projection}", 1, 0, 0, links)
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
                # Publication and republication already warmed the reopened handle.
                if corpus == 512:
                    check_checkpoint_reads(metrics, prefix + "_rooting", 5, 0)
                elif metrics[prefix + "_rooting_shard_reads"] < 1 or metrics[prefix + "_rooting_shard_gets"]:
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

def validate_checkpoint_s3(metrics):
    if metrics.get("s3_validated") != 1 or metrics.get("s3_working_bytes", 0) <= 0:
        raise common.BenchmarkError("incomplete S3 checkpoint fixture")
    for width in (1, 2, 3, 4, 5, 8):
        for phase in ("cold", "repeat"):
            check_checkpoint_reads(metrics, f"s3_off_{width}_{phase}", width, width)
    for size, gets in (("half", 4), ("short", 1), ("full", 0)):
        check_checkpoint_reads(metrics, f"s3_{size}_8_cold", 8, 8)
        check_checkpoint_reads(metrics, f"s3_{size}_8_repeat", 8, gets)
    for callers in (1, 2, 4, 5):
        check_checkpoint_reads(metrics, f"s3_shared_{callers}", callers, 1)
    for case in ("s3_uneven", "s3_slow_first", "s3_slow_last"):
        check_checkpoint_reads(metrics, case, 8, 8)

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
    # Each complete 1,024-key window has one 512-key batch per shard.
    for count, reads in ((511, 2), (512, 2), (513, 3), (1023, 2), (1024, 2),
                         (1025, 4), (4095, 8), (4096, 8), (4097, 9)):
        check_checkpoint_reads(metrics, f"witness_interleaved_{count}", reads, 0)
    # At 2,048 retained objects a single dense scan replaces sparse 1,024-key pages.
    for count in (1023, 1024, 1025, 2047, 2048, 2049):
        check_checkpoint_reads(metrics, f"retain_{count}", 2 if 1024 < count < 2048 else 1, 0)

def validate_isolated(metrics, probe):
    if probe == "s3wal-publication-isolated":
        prefix = "s3wal_b512_warm"
        check_publication_case(metrics, prefix, ("before", "after"))
        check_checkpoint_reads(metrics, prefix + "_before", 0, 0)
        check_checkpoint_reads(metrics, prefix + "_after", 1, 0)
        phases = ("coordination_wait", "snapshot", "validation", "payload_prepare", "state_commit", "payload_finish")
        for part in ("before", "after"):
            if any(f"{prefix}_{part}_phase_{phase}_nanos" not in metrics for phase in phases):
                raise common.BenchmarkError(f"incomplete isolated publication phases: {part}")
    else:
        if metrics.get("collection_validated") != 1:
            raise common.BenchmarkError("invalid isolated retention")
        if probe == "s3wal-collection-dense":
            check_checkpoint_reads(metrics, "retain_2048", 1, 0)
        else:
            check_checkpoint_reads(metrics, "retain_2047", 2, 0)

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
    parser.add_argument("--rooting-groups", type=rooting_groups, default=ROOTING_GROUPS,
                        help="comma-separated case groups the rooting-verification probe runs")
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
        "CASITA_S3WAL_CHECKPOINT_CORPORA": ",".join(map(str, args.checkpoint_corpora)),
        "CASITA_ROOTING_GROUPS": ",".join(args.rooting_groups)}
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
            if args.probe == "s3wal-checkpoint-s3":
                validate_checkpoint_s3(metrics)
            if args.probe in ("s3wal-collection-dense", "s3wal-collection-sparse", "s3wal-publication-isolated"):
                validate_isolated(metrics, args.probe)
            if args.probe == "s3wal-checkpoint-memory":
                validate_checkpoint_memory(metrics)
            if args.probe == "s3wal-checkpoint-replay":
                validate_checkpoint_replay(metrics)
            if args.probe == "s3wal-checkpoint-traversal":
                validate_checkpoint_traversal(metrics)
            if args.probe == "s3wal-publication-checkpoints":
                validate_checkpoint_publication(metrics, args.checkpoint_corpora)
            if args.probe == "rooting-verification":
                for group in args.rooting_groups:
                    for case in rooting_cases(group):
                        if not rooting_case_valid(metrics, case):
                            raise common.BenchmarkError(f"missing or invalid rooting case: {case}")
                        if not case.startswith("rooting_sqlite_"):
                            check_shard_counts(metrics, case, *ROOTING_READS[case])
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
