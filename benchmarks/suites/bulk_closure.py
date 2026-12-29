"""Fresh-process bulk publication probes with optional alternating comparisons."""
import argparse
import hashlib
import itertools
import json
import os
import shutil
import sys
from pathlib import Path
import tempfile

from benchmarks.suites import repository as common
from benchmarks.suites.pack.catalog import build_probe_binary

TEST = "repository::bulk_closure::benchmark_bulk_closure"
COMPACTION_TEST = "blob::pack::sidecars::bulk_compaction::benchmark_bulk_compaction"
SHARD_TEST = "blob::local_durability::tests::benchmark_index_shards"
SIZES = (1, 2, 15, 16, 17, 32, 63, 64, 65, 66, 127, 128, 129, 255, 256, 257, 400, 511, 512, 513, 528)
SHAPES = tuple("-".join(mode) for mode in itertools.product(
    ("cold", "populated"), ("distinct", "shared"), ("verified", "staged")))
DURABLE = {f"durable-{prefix}{count}": count for prefix in ("", "warm-") for count in (1, 2, 16)}
# Expected index writes. Each case publishes a single directory. The first
# full branch has 16 children and exceeds the 16 concurrent writes by one.
BAO_INDEXES = {f"bao-{state}-{size}": int(size > 16384)
               for state in ("cold", "populated") for size in (16384, 16385)}
BAO_INDEXES.update({"bao-files-127": 1, "bao-files-128": 1, "bao-files-129": 17,
                    "bao-warm-128": 1, "bao-warm-129": 17,
                    "bao-nodes-3": 3, "bao-nodes-15": 15, "bao-nodes-16": 16})
# Existing entries stay live. The first new blob can fill a leaf, split it,
# or change just one leaf of a branch. Batch edits start with the same branch.
BAO_EDITS = {f"bao-{state}-{count}": (writes, length) for state in ("edit", "edit-warm")
             for count, writes, length in ((127, 1, 7264), (128, 17, 7322), (129, 2, 7380))}
BAO_EDITS.update({f"bao-replace-{n}": (writes, 7380)
                  for n, writes in ((2, 3), (15, 12), (16, 12), (17, 12), (32, 17), (128, 17))})
BAO_INDEXES.update({case: writes for case, (writes, _) in BAO_EDITS.items()})
# Physical files and distinct parents. Linux Btrfs batches with at least
# 128 files can issue 32 writes. Bao uses one digest byte for 256 shards.
SHARDS = {f"shards-{files}-{dirs}": (files, dirs)
          for files in (2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33, 127, 128, 129, 255, 256, 257, 512)
          for dirs in (1, min(files, 256))}
SHARDS.update({f"shards-{files}-{dirs}": (files, dirs)
               for files, dirs in ((16, 15), (17, 16), (32, 16), (256, 16), (256, 128), (512, 16))})
SHARD_LENGTHS = {f"shards-64-32-{length}": length for length in (256, 1024, 4095, 4096, 4097, 16 + 128 * 72)}
SHARDS.update(dict.fromkeys(SHARD_LENGTHS, (64, 32)))
LOCAL = {**DURABLE, **dict.fromkeys(BAO_INDEXES, 1),
         **{case: files for case, (files, _) in SHARDS.items()}}
SPECIAL = {"concurrent": 128, "glibc": 1, "project16": 409, "project512": 409}
# Total indexed roots, affected 16-root packs, removals per affected pack.
# Eight removals trigger physical repacking. Sixteen retire a pack outright.
COMPACTION = {f"compact-{total}-{packs}-{remove}": (packs, remove)
              for total, packs in ((128, 1), (129, 1), (4096, 1), (4096, 2), (4096, 64), (4096, 256))
              for remove in (7, 8, 9)}
COMPACTION.update({"compact-129-2-8": (2, 8), "compact-4096-1-1": (1, 1), "compact-4096-1-16": (1, 16)})
COMPACTION.update({f"compact-{total}-1-8": (1, 8) for total in (127, 130)})
# Seven survivors per pack. Ninety packs exactly fill the 630-row limit.
COMPACTION.update({f"compact-4096-{packs}-9": (packs, 9) for packs in (89, 90, 91)})
SPECIAL.update({case: packs * remove for case, (packs, remove) in COMPACTION.items()})
# Direct writers share one shard tree, compactions have separate catalogs.
# One process per sample keeps the descriptor limit and runtime shared.
WRITERS = {f"writers-{n}-{case}": (n, case)
           for case in ("shards-127-127", "shards-128-128", "shards-129-129",
                        "shards-256-128", "compact-4096-64-8")
           for n in (1, 2, 4, 8) if n < 8 or case in SHARDS}
# Restrict only the fresh probe. The parent runner keeps its own limits.
NOFILE = {f"writers-{n}-shards-{files}-{files}-nofile-{limit}": limit
          for n, limit in ((1, 32), (2, 48), (4, 96), (8, 192))
          for files in (127, 128, 129)}
NOFILE.update({f"writers-1-shards-128-128-nofile-{limit}": limit for limit in (63, 64, 65)})
WRITERS.update({case: WRITERS[case.partition("-nofile-")[0]] for case in NOFILE})
LOCAL.update({name: n * (LOCAL[case] if case in SHARDS else SPECIAL[case])
              for name, (n, case) in WRITERS.items()})
# Two roots and 254 children fill a metadata page. At 285 children
# each encoded directory first exceeds the 16 KiB Bao block size.
SPECIAL.update({f"shared-fanout-{width}": 2 for width in (253, 254, 255, 256, 257, 284, 285, 511, 512, 513)})


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--probe-binary", type=Path)
    baseline = parser.add_mutually_exclusive_group()
    baseline.add_argument("--baseline-binary", type=Path)
    baseline.add_argument("--compare-per-root", action="store_true",
                          help="alternate the original verifier and shared pages in the same binary")
    baseline.add_argument("--compare-point-links", action="store_true",
                          help="alternate batched and individual file link reads in the same binary")
    baseline.add_argument("--compare-serial-inventory", action="store_true",
                          help="also read sibling indexes serially in physical compaction cases")
    parser.add_argument("--compare-file-workers", type=int, nargs="+", choices=(1, 4, 8, 16, 32), default=[],
                        help="also run local Bao writes at these limits, keeping directory syncs fixed")
    parser.add_argument("--skip-walk-timers", action="store_true",
                        help="disable queue, visited-set and proof timers in both variants")
    parser.add_argument("--backend", choices=("memory", "local"), action="append")
    parser.add_argument("--case", choices=(*SHAPES, *SPECIAL, *LOCAL), action="append")
    parser.add_argument("--roots", type=int, nargs="+", choices=SIZES)
    parser.add_argument("--profile", choices=("smoke", "standard"), default="standard")
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument("--output", type=Path, required=True)
    return parser


def nofile_supported(limit):
    if sys.platform != "linux" or not shutil.which("prlimit"):
        return False
    import resource
    soft, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
    return soft == resource.RLIM_INFINITY or soft >= limit


def matrix(args):
    smoke = args.profile == "smoke"
    shapes = ((SHAPES[0], SHAPES[-1], "concurrent", "shared-fanout-254", "shared-fanout-255",
               "compact-128-1-8", "compact-129-1-7", "compact-129-1-8", "compact-129-2-8")
              if smoke else (*SHAPES, *SPECIAL))
    for backend in args.backend or ("memory", "local"):
        local = (("durable-1", "durable-2", "durable-warm-2", "bao-cold-16384", "bao-cold-16385",
                  "bao-nodes-16", "bao-files-129", "bao-edit-129", "bao-replace-16",
                  "shards-16-16", "shards-17-16", "shards-32-1", "shards-64-32-4096",
                  "shards-127-127", "shards-128-128", "shards-129-129", "writers-2-shards-128-128",
                  "writers-1-shards-128-128-nofile-32")
                 if smoke else tuple(LOCAL))
        defaults = (*shapes, *local) if backend == "local" else shapes
        for case in args.case or defaults:
            if case in LOCAL:
                if case in NOFILE and not nofile_supported(NOFILE[case]):
                    continue
                if backend == "local" and (os.name == "posix" or (case not in SHARDS and case not in WRITERS)):
                    yield backend, case, LOCAL[case]
                continue
            sizes = (SPECIAL[case],) if case in SPECIAL else args.roots or ((15, 16, 17) if smoke else SIZES)
            for size in sizes:
                yield backend, case, size


def file_worker_case(backend, case):
    # Constrained samples exercise the default policy, never a forced limit
    # that could exhaust the probe's descriptor budget.
    return (backend == "local" and case not in NOFILE
            and (case in WRITERS or case in SHARDS or BAO_INDEXES.get(case, 0) > 1
                 or case.startswith("compact-4096-")))


def file_work(metrics, case, workers):
    label = f"bao_shard_workers_{workers or 'default'}_calls"
    count = metrics.get("bao_index_put_calls", 0)
    if (count < 2 or metrics.get(label) != WRITERS.get(case, (1, case))[0]
            or any(metrics.get(f"bao_shard_{phase}_calls") != count
                   for phase in ("create", "write", "file_sync", "rename"))
            or not metrics.get("bao_shard_write_bytes")):
        raise common.BenchmarkError(f"incomplete file worker comparison for {case}: {metrics}")
    return {key: metrics.get(key, 0) for key in
            ("bao_shard_write_bytes", "bao_shard_file_sync_calls", "bao_shard_directory_sync_calls",
             "catalog_file_sync_calls", "catalog_directory_sync_calls", "bao_index_read_bytes",
             "bao_pack_read_bytes", "bao_pack_put_calls", "metadata_calls")}


def check_writers(data, case, writers):
    durations = {k for k in data if k.startswith("writer_") and k.endswith("_ns")}
    if (durations != {f"writer_{i}_ns" for i in range(writers)}
            or any(not 0 < data[k] <= data.get("wall_ns", 0) for k in durations)):
        raise common.BenchmarkError(f"incomplete writer measurements for {case}: {data}")
    if "fd_initial" in data or "fd_peak_sampled" in data:
        peak = data.get("fd_peak_sampled", 0)
        if not 0 < data.get("fd_initial", 0) <= peak <= NOFILE.get(case, peak):
            raise common.BenchmarkError(f"invalid descriptor observation for {case}: {data}")
    count = data.get("bao_index_put_calls")
    if (not count or data.get("bao_shard_file_sync_calls") != count
            or data.get("bao_index_ancestors_calls") != writers
            or sum(data.get(f"bao_shard_workers_{n}_calls", 0) for n in (1, 4, 8, 16, 32)) != writers):
        raise common.BenchmarkError(f"incomplete writer durability for {case}: {data}")
    if case in NOFILE and NOFILE[case] < 64 and data.get("bao_shard_workers_16_calls") != writers:
        raise common.BenchmarkError(f"expanded file budget with a low descriptor limit for {case}")


def parse(output, case, size, *, external_probe=False):
    rows = [json.loads(row.partition("bulk ")[2]) for row in output.splitlines() if "bulk " in row]
    if len(rows) != 1 or "test result: ok. 1 passed;" not in output:
        raise common.BenchmarkError("expected exactly one passing bulk publication test")
    data = rows[0]
    writers, shape = WRITERS.get(case, (1, case))
    if case in WRITERS:
        check_writers(data, case, writers)
    if shape in SHARDS:
        batch, parents = SHARDS[shape]
        files, dirs = writers * batch, writers * parents
        synced = data.get("bao_shard_directory_sync_calls")
        # External comparison probes can sync per file or per distinct shard.
        expected = (dirs, files) if external_probe and case not in WRITERS else (files if batch <= 16 else dirs,)
        expected_bytes = files * SHARD_LENGTHS.get(shape, 1024)
        check_bytes = case in WRITERS or not external_probe or "bao_shard_write_bytes" in data
        if (size != files or not data.get("wall_ns")
                or (check_bytes and data.get("bao_shard_write_bytes") != expected_bytes)
                or data.get("bao_index_put_calls") != files
                or data.get("bao_shard_file_sync_calls") != files
                or data.get("catalog_file_sync_calls") != files
                or synced not in expected
                or data.get("bao_index_ancestors_calls") != writers
                or data.get("catalog_directory_sync_calls") != synced + 3 * writers):
            raise common.BenchmarkError(f"unexpected shard durability work for {case}: {data}")
        return data
    if shape in COMPACTION:
        packs, remove = COMPACTION[shape]
        reads = packs if remove < 16 else 0
        separate = packs if 8 <= remove < 16 else 0
        capacity = (65536 - 12) // (64 + 40)
        together = (separate * (16 - remove) + capacity - 1) // capacity
        if (size != writers * packs * remove or not data.get("wall_ns")
                or data.get("bao_compact_calls") != writers or data.get("sidecar_prepare_calls") != writers
                or not data.get("bao_index_read_calls") or not data.get("bao_index_read_bytes")
                or not data.get("bao_index_put_calls")
                or data.get("bao_pack_read_calls", 0) != writers * reads
                or data.get("bao_pack_read_bytes", 0) != writers * reads * (12 + 16 * (64 + 40))
                or data.get("bao_pack_put_calls", 0) not in (writers * separate, writers * together)):
            raise common.BenchmarkError(f"unexpected physical compaction for {case}: {data}")
        return data
    if case in ("shared-fanout-284", "shared-fanout-285"):
        # Both parents encode to the same length. Keep these cases on
        # opposite sides of the first outboard even if the fixture changes.
        large = data.get("payload_bytes", 0) > 2 * 16 * 1024
        if large != (case == "shared-fanout-285"):
            raise common.BenchmarkError(f"unexpected directory size for {case}: {data}")
    expected = {"project16": 52, "project512": 28, "concurrent": 4}.get(case, (size + 511) // 512)
    if case in BAO_INDEXES:
        indexes = BAO_INDEXES[case]
        packs = int(indexes > 0)
        prepared = data.get("bao_index_prepare_calls", 0)
        commits = data.get("bao_index_commit_calls", 0)
        if (size != 1 or data.get("state_commit_calls") != 1 or data.get("witness_items") != 1
                or data.get("chunk_pack_put_calls") != 1
                or data.get("bao_pack_put_calls", 0) != packs
                or data.get("bao_index_put_calls", 0) + prepared != indexes
                or prepared not in (0, indexes) or commits != (prepared + 15) // 16):
            raise common.BenchmarkError(f"unexpected Bao publication for {case}: {data}")
        if case in BAO_EDITS and (data.get("payload_bytes") != BAO_EDITS[case][1]
                                  or not data.get("bao_index_read_calls")
                                  or not data.get("bao_index_read_bytes")):
            raise common.BenchmarkError(f"expected a populated Bao index for {case}: {data}")
    if case in DURABLE:
        expected = DURABLE[case]
        if (size != expected or data.get("state_commit_calls") != expected
                or data.get("catalog_root_calls") != expected or data.get("pack_flush_calls") != expected
                or data.get("witness_items") != expected or not data.get("catalog_file_sync_calls")):
            raise common.BenchmarkError(f"incomplete local preparation for {case}: {data}")
    formats = {"project16": 813, "project512": 813, "glibc": 148, "concurrent": 4 * size}.get(case, size)
    if (data["verify_calls"] != expected or not data["wall_ns"] or data["witness_items"] < size
            or data.get("format_calls") != formats or not data.get("payload_bytes")):
        raise common.BenchmarkError(f"incomplete {case} publication: {data}")
    # A stale revision rebuilds the mutation from the existing proof. Each
    # writer must still verify once and submit exactly its own witnesses.
    if case == "concurrent":
        attempts = data["mutation_calls"]
        if attempts < expected or data["witness_items"] != attempts * size:
            raise common.BenchmarkError(f"incorrect witnesses on retry: {data}")
        data["retries"] = attempts - expected
    data["metadata_calls"] = sum(data.get(k + "_calls", 0) for k in ("records", "point", "validated", "root"))
    return data


def digest(binary):
    with binary.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def inventory_work(metrics, variant):
    limit = 1 if variant == "serial" else 16
    if (metrics.get("bao_inventory_limit_items") != limit
            or metrics.get("bao_inventory_limit_calls") != 1
            or metrics.get("bao_inventory_calls") != 1):
        raise common.BenchmarkError(f"expected one inventory with concurrency {limit}")
    return {key: metrics.get(key, 0) for key in
            ("bao_index_read_calls", "bao_index_read_bytes", "bao_index_put_calls",
             "bao_pack_read_calls", "bao_pack_read_bytes", "bao_pack_put_calls")}


def check_link_control(metrics, variant, case, timers):
    if not timers and any(f"{name}_calls" in metrics for name in
                          ("queue", "reachable", "proof_lookup", "proof_update")):
        raise common.BenchmarkError("probe did not disable traversal timers")
    if case in DURABLE and metrics.get("catalog_marker_calls") != 1:
        raise common.BenchmarkError("a single protected session must durably write its marker once")
    if not case.startswith("shared-fanout-"):
        return
    width = int(case.removeprefix("shared-fanout-"))
    # Two parents leave 254 slots. Each file outside the page can be
    # read by the presence check, format verifier and walk of both parents.
    cached = min(width, 254)
    points = metrics.get("point_calls", 0)
    reads = metrics.get("records_items", 0) + points
    if variant == "points":
        valid_points = points == 2 * (width - cached)
    else:
        # A trailing single file may already be on the shared page.
        valid_points = points <= 2 * (width % 256 == 1)
    if (not valid_points or metrics.get("validated_items") != 2 or
            not width <= reads <= cached + 6 * (width - cached)):
        raise common.BenchmarkError(f"unexpected {variant} link verification for {case}: {metrics}")


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.repetitions < 1:
        parser.error("repetitions must be positive")
    if not any(matrix(args)):
        parser.error("select an available backend and case. Descriptor limits require Linux with prlimit")
    if args.compare_serial_inventory and not any(case in COMPACTION for _, case, _ in matrix(args)):
        parser.error("--compare-serial-inventory needs at least one compaction case")
    if args.compare_file_workers:
        if args.baseline_binary or args.compare_per_root or args.compare_point_links:
            parser.error("--compare-file-workers requires a single probe binary")
        if not any(file_worker_case(b, case) for b, case, _ in matrix(args)):
            parser.error("--compare-file-workers needs a local multi-file Bao case")
    binaries = {"candidate": (args.probe_binary or build_probe_binary()).resolve()}
    if args.baseline_binary:
        binaries["baseline"] = args.baseline_binary.resolve()
    if args.compare_per_root:
        binaries["per-root"] = binaries["candidate"]
    if args.compare_point_links:
        binaries["points"] = binaries["candidate"]
    if args.compare_serial_inventory:
        binaries["serial"] = binaries["candidate"]
    worker_limits = {f"workers-{limit}": limit for limit in args.compare_file_workers}
    for variant in worker_limits:
        binaries[variant] = binaries["candidate"]
    hashes = {name: digest(path) for name, path in binaries.items()}
    with tempfile.TemporaryDirectory(prefix="casita-bulk-") as directory:
        work = Path(directory)
        result = dict(schema_version=1, result_schema="casita.bulk-closure.v1",
                      suite_id="state-and-publication", profile=args.profile,
                      environment=common.environment_metadata(work), binary_sha256=hashes,
                      walk_timers=not args.skip_walk_timers, samples=[])
        for rep in range(1, args.repetitions + 1):
            for backend, case, size in matrix(args):
                env = dict(os.environ, CASITA_BULK_BACKEND=backend, CASITA_BULK_CASE=case.partition("-nofile-")[0],
                           CASITA_BULK_ROOTS=str(size))
                env.pop("CASITA_BULK_SKIP_WALK_TIMERS", None)
                if args.skip_walk_timers:
                    env["CASITA_BULK_SKIP_WALK_TIMERS"] = "1"
                reference = None
                compare_files = worker_limits and file_worker_case(backend, case)
                for variant in (reversed(binaries) if rep % 2 else binaries):
                    if variant == "serial" and case not in COMPACTION:
                        continue
                    if variant in worker_limits and not compare_files:
                        continue
                    env.pop("CASITA_BULK_FILE_WORKERS", None)
                    if variant in worker_limits:
                        env["CASITA_BULK_FILE_WORKERS"] = str(worker_limits[variant])
                    env.pop("CASITA_BULK_PER_ROOT", None)
                    env.pop("CASITA_BULK_POINT_LINKS", None)
                    env.pop("CASITA_BULK_SERIAL_INVENTORY", None)
                    if variant == "serial":
                        env["CASITA_BULK_SERIAL_INVENTORY"] = "1"
                    if variant == "per-root":
                        env["CASITA_BULK_PER_ROOT"] = "1"
                    if variant == "points":
                        env["CASITA_BULK_POINT_LINKS"] = "1"
                    _, shape = WRITERS.get(case, (1, case))
                    test = COMPACTION_TEST if shape in COMPACTION else TEST
                    if shape in SHARDS:
                        test = SHARD_TEST
                    command = [str(binaries[variant]), test, "--exact", "--ignored", "--nocapture"]
                    if case in NOFILE:
                        command = ["prlimit", f"--nofile={NOFILE[case]}:", "--", *command]
                    stats = common.measured_command(common.CommandSpec([command], work, env),
                                                    work / "stdout", work / "stderr")
                    metrics = parse((work / "stdout").read_text(), case, size,
                                    external_probe=args.probe_binary is not None or variant == "baseline")
                    if args.compare_point_links or (variant == "candidate" and not args.baseline_binary):
                        check_link_control(metrics, variant, case, not args.skip_walk_timers)
                    if shape in SHARDS:
                        work_done = {key: metrics[key] for key in ("bao_index_put_calls", "bao_shard_file_sync_calls")}
                    elif case in COMPACTION and args.compare_serial_inventory:
                        work_done = inventory_work(metrics, variant)
                    elif shape in COMPACTION:
                        work_done = {key: metrics.get(key, 0) for key in
                                     ("bao_index_put_calls", "bao_pack_read_bytes")}
                    else:
                        work_done = {key: metrics[key] for key in ("payload_bytes", "format_calls")}
                        if case != "concurrent":
                            work_done["witness_items"] = metrics["witness_items"]
                    if compare_files:
                        work_done.update(file_work(metrics, case, worker_limits.get(variant)))
                    if reference is not None and work_done != reference:
                        raise common.BenchmarkError(f"{case} verification differs: {work_done} vs {reference}")
                    reference = work_done
                    if backend == "local" and shape not in COMPACTION and shape not in SHARDS:
                        # Each non-empty validation key issues one SQL statement.
                        # All object batches in the envelope cases fit a single SQL page.
                        metrics["lookup_statements"] = (metrics["metadata_calls"] -
                                                        metrics.get("validated_calls", 0) +
                                                        metrics.get("validated_items", 0))
                    sample = dict(status="ok", operation=case, implementation="casita", variant=variant,
                                  backend=backend, roots=size, repetition=rep, metrics=metrics, **stats)
                    result["samples"].append(sample)
                    print(variant, backend, case, size, metrics["wall_ns"], flush=True)
        if hashes != {name: digest(path) for name, path in binaries.items()}:
            raise common.BenchmarkError("probe binary changed during measurement")
        common.write_atomic(args.output, json.dumps(result, indent=2) + "\n")
    return 0
