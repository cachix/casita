"""Full logical and physical collection planning across spill boundaries."""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import pathlib
import random
import statistics
import subprocess
import tempfile
from dataclasses import asdict, dataclass

from benchmarks import cli
from benchmarks.suites import repository as common
from benchmarks.suites.metadata_collection import CARGO_ARGUMENTS, positive_csv
from benchmarks.suites.pack.catalog import parse_probe_binary

PROBE = "repository::collection_inventory_tests::benchmark_collection_inventory"
CORRECTNESS = "exact preview and sweep; all live reads; shared edges; manifest shape and elision; unchanged preview revision; spill cleanup"
SHAPES = ("repeated", "distinct", "shared", "large")


@dataclass(frozen=True)
class Fixture:
    shape: str
    count: int
    manifest_chunks: int = 2

    @property
    def file_chunks(self):
        # One file has an elided manifest. Count unique digests across all files.
        if self.shape == "repeated":
            return self.count
        if self.shape == "shared":
            return self.count + 1
        return (self.count - 1) * self.manifest_chunks + 1

    @property
    def in_memory(self):
        return self.count * 16 + 128 + self.file_chunks

    @property
    def boundary(self):
        # The two-file large case has one extra chunk for the directory.
        return self.file_chunks + 1 if self.shape == "large" else self.count + 1

    def limits(self):
        n = self.boundary
        return sorted({17, n - 1, n, n + 1, self.in_memory})


def fixtures(profile, shapes, counts, manifest_chunks):
    for shape in shapes:
        if shape == "large":
            sizes = manifest_chunks or ([257] if profile == "smoke" else [255, 256, 257, 4096])
            for size in sizes:
                yield Fixture(shape, 2, size)
            continue
        if profile == "smoke":
            defaults = [254, 255, 256, 257] if shape == "repeated" else [257]
        else:
            # The logical scan includes five orphans and a directory. The
            # manifest scan omits one live file. The live set adds the directory.
            defaults = [249, 250, 251, 252, 254, 255, 256, 257, 8192]
        for count in counts or defaults:
            yield Fixture(shape, count)


def parse_sample(stdout, fixture, memory_limit):
    lines = [line.removeprefix(f"test {PROBE} ... ") for line in stdout.splitlines()]
    try:
        cases = [json.loads(line.removeprefix("collection_inventory_sample "))
                 for line in lines if line.startswith("collection_inventory_sample ")]
    except json.JSONDecodeError as error:
        raise common.BenchmarkError("invalid collection inventory JSON") from error
    if "test result: ok. 1 passed; 0 failed;" not in stdout or len(cases) != 1:
        raise common.BenchmarkError("inventory probe must execute one passing test and emit one case")
    case = cases[0]
    expected = dict(**asdict(fixture), file_chunks=fixture.file_chunks, memory_limit=memory_limit,
                    logical_removed=5, payloads_removed=5, chunks_removed=5, correctness=CORRECTNESS)
    if not isinstance(case, dict) or any(type(case.get(k)) is not type(v) or case[k] != v
                                         for k, v in expected.items()):
        raise common.BenchmarkError("wrong inventory configuration or correctness gate")
    if any(type(case.get(k)) is not int or case[k] < 0
           for k in ("spill_files", "spill_peak_bytes")):
        raise common.BenchmarkError("invalid inventory counters")
    seconds = case.get("seconds")
    if type(seconds) not in (int, float) or not math.isfinite(seconds) or seconds <= 0:
        raise common.BenchmarkError("invalid inventory duration")
    if ((memory_limit <= fixture.boundary and case["spill_files"] == 0)
            or (memory_limit >= fixture.in_memory and case["spill_files"] != 0)):
        raise common.BenchmarkError("inventory spill or garbage gate failed")
    return case


def save(args, result):
    common.write_atomic(args.output, json.dumps(result, indent=2) + "\n")
    lines = ["# Collection inventory", "",
             "The fixture uses memory metadata, one live directory, shared edges and five orphan objects.",
             "Timing includes collection lock acquisition, logical marking and full physical planning.",
             "Setup, plan disposal, a separate collecting pass and exhaustive retained-data audits are outside timing.",
             "Process RSS includes setup and audits.",
             "", f"Complete: {result['complete']}", "",
             "| Shape | Files | Chunks per manifest | Memory keys | Rep | Plan ms | Spill files | Peak spill bytes | RSS bytes |",
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for sample in result["samples"]:
        lines.append(
            f"| {sample['shape']} | {sample['entries']} | {sample['manifest_chunks']} | "
            f"{sample['spill_memory_objects']} | {sample['repetition']} | {sample['wall_seconds'] * 1000:.3f} | "
            f"{sample['metrics']['spill_files']} | {sample['metrics']['spill_peak_bytes']} | {sample['max_rss_bytes']} |"
        )
    if "error" in result:
        lines += ["", f"Error: {result['error']}"]
    common.write_atomic(args.report or args.output.with_suffix(".md"), "\n".join(lines) + "\n")


def validate_matrix(result):
    """Require one successful process and audited sample for every scheduled case."""
    if result.get("complete") is not True:
        raise ValueError("incomplete collection inventory matrix cannot be compared")
    config = result["configuration"]
    expected = set()
    for layout in config["fixtures"]:
        fixture = Fixture(**layout)
        for limit in config["memory_limits"] or fixture.limits():
            for repetition in range(1, config["repetitions"] + 1):
                expected.add((fixture, limit, repetition))
    schedule = result["schedule"]
    if not expected or len(schedule) != len(expected):
        raise ValueError("incomplete collection inventory schedule")
    for item, process, sample in zip(schedule, result["processes"], result["samples"], strict=True):
        fixture = Fixture(item["shape"], item["count"], item["manifest_chunks"])
        key = (fixture, item["memory_limit"], item["repetition"])
        observed = (Fixture(sample["shape"], sample["entries"], sample["manifest_chunks"]),
                    sample["spill_memory_objects"], sample["repetition"])
        if (key not in expected or key != observed or sample["status"] != "ok"
                or process["exit_code"] != 0 or any(process.get(k) != v for k, v in item.items())):
            raise ValueError("invalid collection inventory process or sample")
        case = parse_sample(process["stdout"], fixture, item["memory_limit"])
        if (sample["case"] != case or sample["wall_seconds"] != case["seconds"]
                or sample["max_rss_bytes"] != process["max_rss_bytes"]
                or any(sample["metrics"][k] != case[k] for k in ("spill_files", "spill_peak_bytes", "chunks_removed"))):
            raise ValueError("collection inventory sample disagrees with probe")
        expected.remove(key)


def paired_report(normalized_sets, baseline, expected_rounds):
    """Compare like fixtures within each rotation, retaining the full range."""
    by_label = {}
    expected = None
    for label, runs in normalized_sets:
        if len(runs) != expected_rounds or not runs:
            raise common.BenchmarkError(f"wrong number of collection inventory rounds for {label}")
        rounds = []
        for run in runs:
            rows = {}
            for observation in run["observations"]:
                scale = observation["scale"]
                key = (scale["shape"], scale["entries"], scale["manifest_chunks"], scale["spill_memory_objects"])
                if key in rows or observation["status"] != "ok" or observation["samples"] != 1:
                    raise common.BenchmarkError(f"invalid collection inventory round for {label}: {key}")
                rows[key] = observation["metrics"]
            if expected is None:
                expected = set(rows)
            if not rows or rows.keys() != expected:
                raise common.BenchmarkError(f"collection inventory matrix changed for {label}")
            rounds.append(rows)
        by_label[label] = rounds

    lines = [
        "# Collection inventory comparison", "",
        "Each row summarizes one fresh process per round. Times and resource counts are medians.",
        "Ratios divide planning times within each round. The range includes all rounds.",
        "RSS covers the full process, including setup and retained-data checks.",
        "See `execution.json` for revisions, build inputs, executable hashes and rotation order.", "",
        "| Shape | Files | Chunks per manifest | Keys | Build | Plan ms | Spill files | Peak spill bytes | RSS bytes | "
        "Reference | Median ratio | Range | Faster |",
        "|---|---:|---:|---:|---|---:|---:|---:|---:|---|---:|---|---:|",
    ]
    for shape, count, chunks, limit in sorted(expected):
        key = (shape, count, chunks, limit)
        previous = baseline
        for label, rounds in by_label.items():
            rows = [r[key] for r in rounds]
            times = [row["wall_seconds"] for row in rows]
            resources = [statistics.median(row[k] for row in rows)
                         for k in ("spill_files", "spill_peak_bytes", "max_rss_bytes")]
            prefix = (f"| {shape} | {count} | {chunks} | {limit} | {label} | "
                      f"{statistics.median(times) * 1000:.3f} | "
                      + " | ".join(str(value).removesuffix(".0") for value in resources))
            if label == baseline:
                lines.append(f"{prefix} | — | — | — | — |")
            else:
                for reference in dict.fromkeys((baseline, previous)):
                    ratios = [time / other[key]["wall_seconds"]
                              for time, other in zip(times, by_label[reference], strict=True)]
                    lines.append(f"{prefix} | {reference} | {statistics.median(ratios):.3f} | "
                                 f"{min(ratios):.3f}–{max(ratios):.3f} | "
                                 f"{sum(r < 1 for r in ratios)}/{len(ratios)} |")
            previous = label
    return "\n".join(lines) + "\n"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=("smoke", "standard"), default="standard")
    parser.add_argument("--shape", action="append", choices=SHAPES, help="repeat to select multiple shapes")
    parser.add_argument("--counts", type=positive_csv, help="live files for repeated, distinct and shared cases")
    parser.add_argument("--manifest-chunks", type=positive_csv, help="chunk counts for the large manifest case")
    parser.add_argument("--memory-limits", type=positive_csv)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--probe-binary", type=pathlib.Path)
    parser.add_argument("--no-build", action="store_true")
    parser.add_argument("--output", type=pathlib.Path, required=True)
    parser.add_argument("--report", type=pathlib.Path)
    args = parser.parse_args(argv)
    if args.repetitions < 1:
        parser.error("repetitions must be positive")
    if args.no_build and args.probe_binary is None:
        parser.error("--no-build requires --probe-binary")
    shapes = args.shape or SHAPES
    if len(set(shapes)) != len(shapes):
        parser.error("each shape must be unique")
    if args.counts and (shapes == ["large"] or min(args.counts) < (3 if "shared" in shapes else 2)):
        parser.error("--counts needs at least two files, three for shared, and only applies to file-count cases")
    if args.manifest_chunks and ("large" not in shapes or min(args.manifest_chunks) < 3):
        parser.error("--manifest-chunks requires the large shape and counts of at least three")
    cases = list(fixtures(args.profile, shapes, args.counts, args.manifest_chunks))
    binary = args.probe_binary
    if binary is None:
        built = subprocess.run(["cargo", *CARGO_ARGUMENTS], cwd=cli.ROOT, capture_output=True, text=True)
        if built.returncode:
            raise common.BenchmarkError(built.stderr or built.stdout)
        binary = parse_probe_binary(built.stdout)
    binary = binary.resolve()
    with binary.open("rb") as handle:
        digest = hashlib.file_digest(handle, "sha256").hexdigest()
    schedule = [(repetition, fixture, limit)
                for repetition in range(1, args.repetitions + 1)
                for fixture in cases
                for limit in args.memory_limits or fixture.limits()]
    random.Random(0xCA517A).shuffle(schedule)
    with tempfile.TemporaryDirectory(prefix="casita-collection-inventory-") as temporary:
        work = pathlib.Path(temporary)
        result = dict(schema_version=1, result_schema="casita.collection-inventory.v2",
                      suite_id="collection-and-fsck", complete=False,
                      environment=common.environment_metadata(work),
                      configuration=dict(profile=args.profile, repetitions=args.repetitions, memory_limits=args.memory_limits,
                                         fixtures=[asdict(f) for f in cases]),
                      schedule=[dict(repetition=r, **asdict(f), memory_limit=m) for r, f, m in schedule],
                      artifacts=[dict(path=str(binary), sha256=digest)],
                      samples=[], processes=[])
        save(args, result)
        try:
            for repetition, fixture, limit in schedule:
                print(f"collection-inventory: {fixture}, memory={limit}, repetition={repetition}", flush=True)
                env = {**os.environ, "CASITA_COLLECTION_INVENTORY_COUNT": str(fixture.count),
                       "CASITA_COLLECTION_INVENTORY_SHAPE": fixture.shape,
                       "CASITA_COLLECTION_INVENTORY_CHUNKS": str(fixture.manifest_chunks),
                       "CASITA_COLLECTION_INVENTORY_MEMORY": str(limit)}
                stdout, stderr = work / "stdout", work / "stderr"
                timing = common.measured_command(common.CommandSpec(
                    [[str(binary), PROBE, "--exact", "--ignored", "--nocapture"]], work, env),
                    stdout, stderr, check=False)
                captured = stdout.read_text()
                result["processes"].append(dict(**timing, **asdict(fixture), memory_limit=limit,
                                               repetition=repetition, stdout=captured, stderr=stderr.read_text()))
                if timing["exit_code"] != 0:
                    raise common.BenchmarkError(f"inventory probe failed ({timing['exit_code']}): {stderr.read_text()}")
                case = parse_sample(captured, fixture, limit)
                result["samples"].append(dict(status="ok", implementation="casita", operation="collection-plan",
                    shape=fixture.shape, entries=fixture.count, manifest_chunks=fixture.manifest_chunks,
                    spill_memory_objects=limit, repetition=repetition,
                    wall_seconds=case["seconds"], max_rss_bytes=timing["max_rss_bytes"], correctness=CORRECTNESS,
                    metrics={k: case[k] for k in ("spill_files", "spill_peak_bytes", "chunks_removed")}, case=case))
                save(args, result)
        except Exception as error:
            result["error"] = str(error)
            save(args, result)
            raise
        result["complete"] = True
        save(args, result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
