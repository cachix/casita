"""Inventory-free cold, warm, cross-root and wide-delta Git closure imports."""
from __future__ import annotations

import argparse
import hashlib
import itertools
import json
import os
import pathlib
import subprocess
import statistics
import tempfile

from benchmarks import cli
from benchmarks.affinity import cpu_affinity, cpu_list
from benchmarks.suites import git_witness_policy
from benchmarks.suites import repository as common
from benchmarks.suites.metadata_collection import positive_csv

PROBE = "benchmark_git_closure_import"
CORRECTNESS = "exact imported/reused counts and exhaustive closure verification"
# Blobs each operation adds beyond the cold tree's files: one new leaf per delta.
ADDED_BLOBS = {"cold": 0, "warm": 0, "subtree-delta": 1, "wide-delta": 2}
# Every configuration that makes one sample's workload differ from another's.
WORKLOAD = ("backend", "files", "file_bytes", "content", "packed", "concurrency", "max_buffered_bytes")
# Per-import resource measurements. Probes that predate them, or platforms
# without /proc, report none; such pairs are summarized by time alone.
RESOURCES = ("written_bytes", "peak_rss_bytes")
ROTATION_COUNTS = (32768, 32769, 65536, 131072)
FRONTIER = 256
PUBLICATION_BATCH = {"local": 4096, "memory": 64}


def decode_group(backend, file_bytes, budget, concurrency):
    return min(FRONTIER, concurrency, PUBLICATION_BATCH[backend], max(1, budget // file_bytes))


def cold_rotations(files, backend, file_bytes, budget, concurrency):
    """Count rotations before the last blob's decode group starts."""
    capacity = 8 * PUBLICATION_BATCH[backend]
    group = decode_group(backend, file_bytes, budget, concurrency)
    # Two trees precede the blobs. Finish the group containing blob 254
    # of the last frontier, even when it extends past publication eight.
    # Later writers span whole frontiers and end at the same group offset.
    last_group_end = min(FRONTIER, ((FRONTIER - 2 + group - 1) // group) * group)
    first_writer = capacity - FRONTIER + last_group_end
    return 0 if files <= first_writer else 1 + (files - first_writer - 1) // capacity


def process_peak(exit_peak, rows):
    """Recover peaks that preceded each Linux high-water reset, including audits."""
    peak = exit_peak
    for row in rows:
        for field in ("prior_peak_rss_bytes", "peak_rss_bytes"):
            value = row.get(field)
            if value is not None:
                if type(value) is not int or value <= 0:
                    raise common.BenchmarkError(f"invalid {field} in benchmark correctness gate")
                peak = max(peak, value)
    return peak


def rotation_expectations(value):
    """Parse FILES=ROTATIONS pairs for the candidate's cold imports."""
    expected = {}
    for part in value.split(","):
        files, separator, rotations = part.partition("=")
        try:
            files, rotations = int(files), int(rotations)
        except ValueError as error:
            raise argparse.ArgumentTypeError("expected comma-separated FILES=ROTATIONS pairs") from error
        if not separator or files < 1 or rotations < 0 or files in expected:
            raise argparse.ArgumentTypeError("expected distinct positive file counts and non-negative rotations")
        expected[files] = rotations
    return expected


def expected_blob_witnesses(operation, files, policy):
    """Stored blob witnesses after `operation`: every imported blob, or none where presence suffices."""
    if not git_witness_policy.STORES_BLOB_WITNESSES[policy]:
        return 0
    return files + ADDED_BLOBS[operation]


def summarize_pairs(samples):
    """Pair identical workloads by repetition; report effects without hiding spread."""
    dimensions = ("operation", *WORKLOAD)
    groups = {}
    for sample in samples:
        if not isinstance(sample.get("root"), str) or not sample["root"]:
            raise common.BenchmarkError("missing or invalid benchmark root identity")
        key = tuple(sample[name] for name in dimensions)
        repetitions = groups.setdefault(key, {})
        pair = repetitions.setdefault(sample["repetition"], {})
        if sample["variant"] in pair:
            raise common.BenchmarkError("duplicate variant in paired measurement")
        pair[sample["variant"]] = sample
    summaries = []
    for key, repetitions in groups.items():
        baseline, candidate, reductions = [], [], []
        for pair in repetitions.values():
            if set(pair) != {"baseline", "candidate"}:
                raise common.BenchmarkError("incomplete paired measurement")
            before, after = pair["baseline"], pair["candidate"]
            if before.get("root") != after.get("root"):
                raise common.BenchmarkError("paired imports produced different root identities")
            baseline.append(before["wall_seconds"])
            candidate.append(after["wall_seconds"])
            reductions.append(100 * (1 - after["wall_seconds"] / before["wall_seconds"]))
        summary = dict(zip(dimensions, key), pairs=len(baseline),
            enough_samples=len(baseline) >= 5,
            baseline_median_seconds=statistics.median(baseline),
            candidate_median_seconds=statistics.median(candidate),
            median_paired_reduction_percent=statistics.median(reductions),
            minimum_paired_reduction_percent=min(reductions),
            maximum_paired_reduction_percent=max(reductions))
        for resource in RESOURCES:
            values = [(pair["baseline"].get(resource), pair["candidate"].get(resource))
                      for pair in repetitions.values()]
            # A zero baseline, such as a warm import that writes nothing, has no ratio.
            if all(before is not None and after is not None and before > 0 for before, after in values):
                summary[f"baseline_median_{resource}"] = statistics.median(before for before, _ in values)
                summary[f"candidate_median_{resource}"] = statistics.median(after for _, after in values)
                deltas = [100 * (1 - after / before) for before, after in values]
                summary[f"median_paired_{resource}_reduction_percent"] = statistics.median(deltas)
                summary[f"minimum_paired_{resource}_reduction_percent"] = min(deltas)
                summary[f"maximum_paired_{resource}_reduction_percent"] = max(deltas)
        summaries.append(summary)
    return summaries


def parse_args(argv):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--profile", choices=("smoke", "standard"), default="standard")
    parser.add_argument("--rotation-profile", action="store_true",
                        help="use the local writer rotation counts and correctness gates")
    parser.add_argument("--revision-role", choices=("baseline", "candidate"),
                        default="candidate", help=argparse.SUPPRESS)
    parser.add_argument("--counts", type=positive_csv)
    parser.add_argument("--max-buffered-bytes", type=positive_csv)
    parser.add_argument("--layout", choices=("loose", "packed", "both"), default="both")
    parser.add_argument("--backend", choices=("memory", "local", "both"))
    parser.add_argument("--file-bytes", type=positive_csv, default=[1024])
    parser.add_argument("--concurrency", type=positive_csv, default=[16])
    parser.add_argument("--content", choices=("repeated", "random", "mixed"), default="repeated")
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument("--expected-rotations", type=rotation_expectations,
                        help="FILES=ROTATIONS writer rotations each candidate cold import must perform")
    parser.add_argument("--probe-binary", type=pathlib.Path)
    parser.add_argument("--baseline-binary", type=pathlib.Path)
    parser.add_argument("--cpu-affinity", type=cpu_list)
    parser.add_argument("--no-build", action="store_true")
    parser.add_argument("--output", type=pathlib.Path, required=True)
    args = parser.parse_args(argv)
    args.backend = args.backend or ("local" if args.rotation_profile else "both")
    if args.max_buffered_bytes is None:
        args.max_buffered_bytes = [64 * 1024 * 1024] if args.rotation_profile else [1023, 1024, 1025, 2047, 2048, 2049]
    if args.repetitions < 1 or (args.no_build and args.probe_binary is None):
        parser.error("positive repetitions and a probe binary with --no-build are required")
    if min(args.file_bytes) < 8:
        parser.error("file sizes must be at least 8 bytes to encode distinct objects")
    if args.revision_role == "baseline" and args.baseline_binary:
        parser.error("a revision baseline cannot be paired with another baseline")
    if args.rotation_profile:
        args.counts = args.counts or list(ROTATION_COUNTS[:2] if args.profile == "smoke" else ROTATION_COUNTS)
        if args.expected_rotations is None:
            if not set(args.counts).issubset(ROTATION_COUNTS):
                parser.error("custom file counts require --expected-rotations")
            # Mixed fixtures interleave 1 KiB blobs in Git object order.
            # If the budget can split a group, file count alone cannot
            # predict where a variable-size group ends.
            if args.content == "mixed":
                backend = "local" if args.backend == "both" else args.backend
                for size, budget in itertools.product(args.file_bytes, args.max_buffered_bytes):
                    width = max(args.concurrency)
                    if decode_group(backend, size, budget, width) != decode_group(backend, 1024, budget, width):
                        parser.error("byte-limited mixed files require --expected-rotations")
            # Keep the count-only report for single configurations. In a
            # matrix the same count can require different numbers of writers.
            if (args.backend != "both"
                    and len(args.file_bytes) == len(args.max_buffered_bytes) == len(args.concurrency) == 1):
                args.expected_rotations = {
                    count: cold_rotations(count, args.backend, args.file_bytes[0],
                                          args.max_buffered_bytes[0], args.concurrency[0])
                    for count in args.counts
                }
    elif args.counts is None:
        args.counts = ([63, 64, 65] if args.profile == "smoke" else
                       [63, 64, 65, 255, 256, 257, 509, 510, 511, 1022, 1023, 10000])
    if args.expected_rotations is not None and set(args.expected_rotations) != set(args.counts):
        parser.error("--expected-rotations must name exactly the file counts")
    return args


def main(argv=None):
    args = parse_args(argv)
    binary = args.probe_binary
    if binary is None:
        built = subprocess.run(["cargo", "test", "--release", "-p", "casita", "--no-default-features", "--features", "native,git,experimental",
                                "--test", "git_closure_import", "--no-run", "--message-format=json"],
                               cwd=cli.ROOT, capture_output=True, text=True)
        if built.returncode:
            raise common.BenchmarkError(built.stderr or built.stdout)
        artifacts = [json.loads(line) for line in built.stdout.splitlines() if line.startswith("{")]
        paths = [item["executable"] for item in artifacts if item.get("reason") == "compiler-artifact"
                 and item.get("target", {}).get("name") == "git_closure_import" and item.get("executable")]
        if len(paths) != 1:
            raise common.BenchmarkError("expected one Git closure benchmark executable")
        binary = pathlib.Path(paths[0])
    binary = binary.resolve()
    variants = [(args.revision_role, binary)]
    if args.baseline_binary:
        variants.insert(0, ("baseline", args.baseline_binary.resolve()))
    artifacts = []
    for variant, executable in variants:
        with executable.open("rb") as source:
            digest = hashlib.file_digest(source, "sha256").hexdigest()
        artifact = dict(variant=variant, path=str(executable), sha256=digest)
        manifest = pathlib.Path(str(executable) + ".build.json")
        if manifest.exists():
            build = json.loads(manifest.read_text())
            if build.get("executable_sha256") != digest:
                raise common.BenchmarkError("build manifest fingerprint does not match executable")
            if not build.get("lockfile_sha256"):
                raise common.BenchmarkError("build manifest is missing its dependency lockfile fingerprint")
            artifact["build"] = build
        artifacts.append(artifact)
    if len(artifacts) == 2 and all("build" in artifact for artifact in artifacts):
        for field in ("lockfile_sha256", "features", "default_features", "rustc_version", "rustflags"):
            if artifacts[0]["build"].get(field) != artifacts[1]["build"].get(field):
                raise common.BenchmarkError(f"paired build manifests differ in {field}")
    if len(artifacts) == 2 and artifacts[0]["sha256"] == artifacts[1]["sha256"]:
        raise common.BenchmarkError("baseline and candidate executables must have distinct hashes")
    by_variant = {artifact["variant"]: artifact for artifact in artifacts}
    counts = args.counts
    layouts = [False, True] if args.layout == "both" else [args.layout == "packed"]
    backends = ["memory", "local"] if args.backend == "both" else [args.backend]
    result = dict(schema_version=1, result_schema="casita.git-closure-import.v1", suite_id="native-git",
                  complete=False, artifacts=artifacts, samples=[], processes=[], configuration=dict(
                      profile=args.profile, counts=counts, byte_budgets=args.max_buffered_bytes, layouts=layouts,
                      backends=backends, file_bytes=args.file_bytes, concurrency=args.concurrency,
                      content=args.content, paired=bool(args.baseline_binary), cpu_affinity=args.cpu_affinity,
                      memory_measurement="maximum of pre-reset peaks, import peaks and GNU time, including setup and audits",
                      import_memory_measurement="peak_rss_bytes is the resident high-water mark during each import, reset just before it",
                      expected_rotations=args.expected_rotations,
                      witness_policy="each probe declares its own; blob witnesses must match it exactly",
                      spill_memory_objects=64, metadata_frontier=FRONTIER,
                      repetitions=args.repetitions, timing="import only; fixture generation and exhaustive audits excluded"))
    with cpu_affinity(args.cpu_affinity), tempfile.TemporaryDirectory(prefix="casita-git-closure-benchmark-") as temporary:
        work = pathlib.Path(temporary)
        result["environment"] = common.environment_metadata(work)
        if hasattr(os, "sched_getaffinity"):
            allowed = sorted(os.sched_getaffinity(0))
            result["environment"]["cpu_affinity"] = allowed
            frequencies = {}
            for cpu in allowed:
                frequency = pathlib.Path(f"/sys/devices/system/cpu/cpu{cpu}/cpufreq/cpuinfo_max_freq")
                if frequency.exists():
                    frequencies[str(cpu)] = int(frequency.read_text().strip())
            result["environment"]["cpu_max_frequencies_khz"] = frequencies
        try:
            matrix = itertools.product(counts, args.max_buffered_bytes, layouts, backends,
                                       args.file_bytes, args.concurrency, range(args.repetitions))
            for count, budget, packed, backend, file_bytes, concurrency, repetition in matrix:
                expected_cold = None
                if args.expected_rotations is not None:
                    expected_cold = args.expected_rotations[count]
                elif args.rotation_profile:
                    expected_cold = cold_rotations(count, backend, file_bytes, budget, concurrency)
                ordered = variants if repetition % 2 == 0 else list(reversed(variants))
                for variant, executable in ordered:
                    env = {**os.environ, "CASITA_GIT_CLOSURE_FILES": str(count), "CASITA_GIT_CLOSURE_BYTES": str(budget),
                           "CASITA_GIT_CLOSURE_PACKED": str(int(packed)),
                           "CASITA_GIT_CLOSURE_BACKEND": backend, "CASITA_GIT_CLOSURE_FILE_BYTES": str(file_bytes),
                           "CASITA_GIT_CLOSURE_CONCURRENCY": str(concurrency), "CASITA_GIT_CLOSURE_CONTENT": args.content}
                    timing = common.measured_command(common.CommandSpec(
                        [[str(executable), PROBE, "--exact", "--ignored", "--nocapture"]], work, env),
                        work / "stdout", work / "stderr", check=False)
                    stdout, stderr = (work / "stdout").read_text(), (work / "stderr").read_text()
                    result["processes"].append(dict(**timing, variant=variant, files=count, budget=budget, packed=packed,
                                                    backend=backend, file_bytes=file_bytes, concurrency=concurrency, content=args.content,
                                                    repetition=repetition, stdout=stdout, stderr=stderr))
                    if timing["exit_code"] != 0:
                        raise common.BenchmarkError(f"Git closure benchmark failed: {stdout}\n{stderr}")
                    rows = [json.loads(line.removeprefix("git_closure_sample ")) for raw in stdout.splitlines()
                            if (line := raw.removeprefix(f"test {PROBE} ... ")).startswith("git_closure_sample ")]
                    if (not all(isinstance(row, dict) for row in rows)
                            or [row.get("operation") for row in rows] != ["cold", "warm", "subtree-delta", "wide-delta"]
                            or "test result: ok. 1 passed; 0 failed;" not in stdout):
                        raise common.BenchmarkError("missing benchmark operations or passing correctness gate")
                    peak = process_peak(timing["max_rss_bytes"], rows)
                    result["processes"][-1]["max_rss_bytes"] = peak
                    for row in rows:
                        if not isinstance(row.get("root"), str) or not row["root"]:
                            raise common.BenchmarkError("missing or invalid benchmark root identity")
                        if (row.get("correctness") != CORRECTNESS or row.get("files") != count
                                or row.get("packed") != packed or row.get("max_buffered_bytes") != budget
                                or row.get("backend") != backend or row.get("file_bytes") != file_bytes
                                or row.get("concurrency") != concurrency or row.get("content") != args.content
                                or type(row.get("wall_nanos")) is not int or row["wall_nanos"] <= 0
                                or any(row.get(resource) is not None
                                       and (type(row[resource]) is not int or row[resource] < 0)
                                       for resource in ("written_bytes", "writer_rotations"))):
                            raise common.BenchmarkError("wrong benchmark configuration or correctness gate")
                        if expected_cold is not None and variant == "candidate":
                            wanted = expected_cold if row["operation"] == "cold" else 0
                            row["expected_writer_rotations"] = wanted
                            if row.get("writer_rotations") != wanted:
                                raise common.BenchmarkError(
                                    f"{row['operation']} import of {count} files rotated its writer "
                                    f"{row.get('writer_rotations')!r} times, expected {wanted} "
                                    f"(backend={backend}, concurrency={concurrency}, "
                                    f"file_bytes={file_bytes}, max_buffered_bytes={budget})")
                        expected = {"cold": (count + 2, 0), "warm": (0, 1),
                                    "subtree-delta": (2, 1), "wide-delta": (2, count)}[row["operation"]]
                        if ((row.get("imported_objects"), row.get("reused_objects")) != expected
                                or (row["operation"] == "warm" and row.get("source_bytes") != 0)):
                            raise common.BenchmarkError("incorrect import/reuse counters")
                        policy = git_witness_policy.declared(by_variant[variant], row)
                        blob_witnesses = expected_blob_witnesses(row["operation"], count, policy)
                        if row.get("blob_witnesses") != blob_witnesses or type(row["blob_witnesses"]) is not int:
                            raise common.BenchmarkError(
                                f"{row['operation']} import under witness policy {policy!r} stored "
                                f"{row.get('blob_witnesses')!r} blob witnesses, expected {blob_witnesses}")
                        result["samples"].append(dict(status="ok", implementation="casita", variant=variant, entries=count,
                            repetition=repetition, wall_seconds=row["wall_nanos"] / 1e9,
                            max_rss_bytes=peak, **row))
                    common.write_atomic(args.output, json.dumps(result, indent=2) + "\n")
            if args.baseline_binary:
                result["paired_summary"] = summarize_pairs(result["samples"])
            result["complete"] = True
        except Exception as error:
            result["error"] = str(error)
            raise
        finally:
            common.write_atomic(args.output, json.dumps(result, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
