"""Measure staging pin batching without increasing the number of open files."""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import statistics
import tempfile

from benchmarks.suites import repository as bench
from benchmarks.suites.pack.catalog import build_probe_binary
from benchmarks.suites.pack.gc import generate_files, unique_positive_csv

PROBE = "metadata::s3wal::tests::benchmark_pin_window"
WINDOWS = (0, 1, 4)
TIMERS = tuple(f"{ms}ms" for ms in WINDOWS)
GROUPS = ("grouped", "opening")
BOUND_MS = 4
SELECTIVE = ("uniform", "bounded")
BATCHED = ("batch", *SELECTIVE)
COMPARISONS = {
    "all": (*TIMERS, *GROUPS, *BATCHED, "reuse"),
    "timers": TIMERS,
    "grouped": ("0ms", "grouped"),
    "opening": ("0ms", *GROUPS),
    "batch": ("0ms", "batch"),
    "uniform": ("0ms", "batch", "uniform"),
    "bounded": ("0ms", *SELECTIVE),
    "packs": ("0ms", "reuse"),
}
SIZES = (8, 15, 16, 17, 127, 128, 129, 511, 512, 513, 1024)
BATCH_FILES = (15, 16, 17)
MIXED_KIB = (8, 127, 128, 129, 1024)
OUTLIERS = {f"outlier-{size}": size for size in (127, 128, 129, 1024)}
SLOW_VARIANTS = COMPARISONS["bounded"]
SLOW_READS = {f"slow-{ms}ms": ms for ms in (0, BOUND_MS - 1, BOUND_MS, BOUND_MS + 1, 10, 100)}
WALK_PAGE_ENTRIES = 1024


def file_sizes(value):
    return [value] if value in ("mixed", "slow") or value in OUTLIERS else unique_positive_csv(value)


def file_size(kib, files, index):
    if kib in SLOW_READS:
        return 8
    if kib == "mixed":
        return MIXED_KIB[index % len(MIXED_KIB)]
    if kib in OUTLIERS:
        return OUTLIERS[kib] if index == files // 2 else 8
    return kib


def uniform_counts(kib, files, width):
    """Count eligible readers and waits from the sorted flat fixture, including its root."""
    if width == 1 or os.name != "posix":
        return 0, 0
    readers = waits = 0
    for page in range(0, files + 1, WALK_PAGE_ENTRIES):
        end = min(page + WALK_PAGE_ENTRIES, files + 1)
        for start in range(page, end, width):
            stop = min(start + width, end)
            # A directory, singleton or streaming entry disqualifies this group.
            if stop > files or stop - start < 2:
                continue
            if all(file_size(kib, files, i) < 128 for i in range(start, stop)):
                readers += stop - start
                waits += stop - start - 1
    return readers, waits


def fixture(source, files, kib):
    if kib in SLOW_READS:
        kib = 8
    if isinstance(kib, int):
        generate_files(source, files, kib * 1024)
        return files if kib < 128 else 0
    source.mkdir()
    small = 0
    for i in range(files):
        size = file_size(kib, files, i)
        small += size < 128
        path = source / f"file-{i:06d}.bin"
        path.write_bytes(bench.deterministic_bytes(f"pack-gc-{i}", size * 1024))
    bench.set_fixed_metadata(source)
    return small


def order(repetition, variants):
    # Rotate first position across repetitions so the control is not always first.
    start = (repetition - 1) % len(variants)
    return variants[start:] + variants[:start]


def delay(variant):
    return int(variant.removesuffix("ms")) if variant in TIMERS else 0


def parse_sample(output, concurrency, variant, expected, small, expected_uniform=None):
    window = delay(variant)
    grouped = variant in GROUPS
    opening = variant == "opening"
    uniform = variant in SELECTIVE
    batch = variant in BATCHED
    reuse = variant == "reuse"
    lines = [line.removeprefix("pin_window ") for line in output.splitlines()
             if line.startswith("pin_window ")]
    if len(lines) != 1 or "test result: ok. 1 passed;" not in output:
        raise bench.BenchmarkError("expected one successful s3-pin-window probe")
    try:
        data = json.loads(lines[0])
    except json.JSONDecodeError as error:
        raise bench.BenchmarkError("malformed pin probe output") from error
    counts = ("window_ms", "file_concurrency", "pin_gets", "pin_puts", "import_nanos",
              "chunk_batches", "chunk_only_batches", "chunks", "waits", "small_readers",
              "eof_waits", "queue_waits", "pack_puts", "queue_bound_ms", "queue_timeouts",
              "queue_bypasses")
    if not isinstance(data, dict) or any(type(data.get(key)) is not int for key in counts):
        raise bench.BenchmarkError("missing or malformed pin counters")
    if (data["window_ms"], data["file_concurrency"]) != (window, concurrency):
        raise bench.BenchmarkError("unexpected pin window or file concurrency")
    valid_packs = data["pack_puts"] == 0 if reuse else data["pack_puts"] > 0
    if data.get("reuse") is not reuse or not valid_packs:
        raise bench.BenchmarkError("unexpected pack upload count or reuse mode")
    if data.get("uniform") is not uniform:
        raise bench.BenchmarkError("unexpected uniform batching mode")
    bound = BOUND_MS if variant == "bounded" else 0
    bypasses = data["queue_bypasses"]
    if (data["queue_bound_ms"] != bound or bypasses < 0
            or not 0 <= data["queue_timeouts"] <= data["queue_waits"]
            or (not bound and (bypasses or data["queue_timeouts"]))):
        raise bench.BenchmarkError("unexpected pin queue deadline counters")
    # Every eligible file except the last in each group either waits or
    # finds the deadline already expired. The first can never bypass.
    observed = (data["small_readers"], data["queue_waits"] + bypasses)
    if uniform and (observed != expected_uniform or data["queue_waits"] < observed[0] - observed[1]):
        raise bench.BenchmarkError(
            f"unexpected uniform batching counts: expected {expected_uniform}, got {observed}")
    readers = small if grouped or batch else 0
    # The last open can turn out to be a streaming file and release every small reader.
    max_waits = readers if opening else max(0, readers - 1)
    if not grouped:
        max_waits = 0
    if (data.get("grouped") is not grouped or data.get("opening") is not opening
            or (not uniform and data["small_readers"] != readers)
            or not 0 <= data["eof_waits"] <= max_waits
            or data.get("batch") is not batch
            or not 0 <= data["queue_waits"] <= (readers if batch else 0)
            or (concurrency == 1 and (data["eof_waits"] or data["queue_waits"]))):
        raise bench.BenchmarkError("unexpected small-file group participation")
    identity = (data.get("root"), data["chunks"])
    if not identity[0] or (expected is not None and identity != expected):
        raise bench.BenchmarkError(
            f"import root or chunk count changed across runs: expected {expected}, got {identity}")
    if not (data["pin_gets"] == 1 and data["import_nanos"] > 0
            and 0 < data["chunk_batches"] <= data["chunks"]
            and 0 <= data["chunk_only_batches"] <= data["chunk_batches"]
            and data["chunk_batches"] < data["pin_puts"]
            and 0 <= data["waits"] <= data["chunk_batches"]
            and (window or data["waits"] == 0)):
        observed = ", ".join(f"{key}={data[key]}" for key in counts)
        raise bench.BenchmarkError(f"invalid pin admission counts: {observed}")
    edits = data.get("ledger_edits")
    if (not isinstance(edits, dict)
            or any(not kind or type(value) is not int or value < 1 for kind, value in edits.items())
            or not edits.get("register.staging")
            or sum(v for k, v in edits.items() if k.startswith("register.")) != edits.get("release")
            or edits.get("chunk", 0) != data["chunk_only_batches"]
            or sum(v for k, v in edits.items() if "chunk" in k.split("+")) != data["chunk_batches"]
            or sum(edits.values()) > data["pin_puts"]):
        raise bench.BenchmarkError(f"inconsistent ledger edit counts: {edits}")
    return data


def check_slow(data, delay_ms, files, concurrency):
    slow = data.get("slow")
    if delay_ms is None:
        if slow is not None:
            raise bench.BenchmarkError("unexpected slow reader")
        return
    peers = min(files, concurrency) - 1
    fields = ("delay_ms", "pause_nanos", "staged", "staged_before_resume", "peers_before_resume")
    if not isinstance(slow, dict) or any(type(slow.get(k)) is not int for k in fields):
        raise bench.BenchmarkError("missing slow reader counters")
    times = slow.get("peer_stage_nanos")
    waits = slow.get("peer_wait_nanos")
    if (slow["delay_ms"] != delay_ms or slow["staged"] != files
            or not delay_ms * 1_000_000 <= slow["pause_nanos"] <= data["import_nanos"]
            or not 0 <= slow["peers_before_resume"] <= peers
            or not 0 <= slow["staged_before_resume"] - slow["peers_before_resume"] <= files - peers - 1
            or any(not isinstance(a, list) or len(a) != peers
                   or any(type(t) is not int for t in a) for a in (times, waits))
            or any(not 0 <= w <= t <= data["import_nanos"] for w, t in zip(waits, times))
            or (not data["queue_waits"] and any(waits))
            or (data["uniform"] and data["small_readers"] and slow["staged_before_resume"]
                and not (data["queue_timeouts"] or data["queue_bypasses"]))):
        raise bench.BenchmarkError(f"inconsistent slow reader counters: {slow}")
    if peers:
        slow["median_peer_stage_nanos"] = statistics.median(times)
        slow["median_peer_wait_nanos"] = statistics.median(waits)


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-boundaries", action="store_true",
                        help="also compare 15, 16 and 17 files at 8 KiB and 16 file slots")
    parser.add_argument("--files", type=int, default=128)
    parser.add_argument("--file-kib", type=file_sizes, default=[*SIZES, "mixed", *OUTLIERS],
                        help="comma-separated positive KiB sizes, mixed, slow, or " + ", ".join(OUTLIERS))
    parser.add_argument("--compare", choices=COMPARISONS, default="all")
    parser.add_argument("--file-concurrency", type=unique_positive_csv, default=[1, 16])
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--probe-binary", type=pathlib.Path)
    parser.add_argument("--output", type=pathlib.Path, required=True)
    return parser


def cases(args):
    variants = COMPARISONS[args.compare]
    if args.file_kib == ["slow"] or (args.compare == "all" and args.batch_boundaries and 8 in args.file_kib):
        limits = args.file_concurrency if args.file_kib == ["slow"] else [16]
        for shape in SLOW_READS:
            yield shape, args.files, limits, SLOW_VARIANTS
            if args.batch_boundaries:
                for files in BATCH_FILES:
                    if files != args.files or 16 not in limits:
                        yield shape, files, [16], SLOW_VARIANTS
    if args.file_kib == ["slow"]:
        return
    for kib in args.file_kib:
        yield kib, args.files, args.file_concurrency, variants
    if args.batch_boundaries:
        for files in BATCH_FILES:
            if files == args.files and 8 in args.file_kib and 16 in args.file_concurrency:
                continue
            edge = ("0ms", *BATCHED) if args.compare == "all" else variants
            yield 8, files, [16], edge


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    if min(args.files, args.repetitions) < 1:
        parser.error("positive files and repetitions required")
    if args.batch_boundaries and args.compare not in ("all", *BATCHED):
        parser.error("--batch-boundaries requires --compare batch, uniform, bounded or all")
    if args.file_kib == ["slow"] and args.compare not in ("all", "bounded"):
        parser.error("--file-kib slow requires --compare bounded or all")
    binary = (args.probe_binary or build_probe_binary()).resolve()
    variants = SLOW_VARIANTS if args.file_kib == ["slow"] else COMPARISONS[args.compare]
    samples = []
    with tempfile.TemporaryDirectory(prefix="casita-pin-window-") as temp:
        work = pathlib.Path(temp)
        environment = bench.environment_metadata(work)
        identities = {}
        for kib, files, limits, compared in cases(args):
            source = work / f"source-{kib}-{files}-{limits[0]}"
            small = fixture(source, files, kib)
            identity = (8 if kib in SLOW_READS else kib, files)
            expected = identities.get(identity)
            slow_ms = SLOW_READS.get(kib)
            for concurrency in limits:
                eligible = uniform_counts(kib, files, concurrency)
                for repetition in range(1, args.repetitions + 1):
                    for variant in order(repetition, compared):
                        print(f"{files} files {kib} KiB concurrency={concurrency} repetition={repetition} "
                              f"variant={variant}", flush=True)
                        env = dict(os.environ, CASITA_PIN_WINDOW_SOURCE=str(source),
                                   CASITA_PIN_WINDOW_FILES=str(concurrency),
                                   CASITA_PIN_WINDOW_MS=str(delay(variant)),
                                   CASITA_PIN_WINDOW_REUSE="1" if variant == "reuse" else "0",
                                   CASITA_PIN_WINDOW_BATCH="1" if variant in BATCHED else "0",
                                   CASITA_PIN_WINDOW_UNIFORM="1" if variant in SELECTIVE else "0",
                                   CASITA_PIN_WINDOW_BOUNDED="1" if variant == "bounded" else "0",
                                   CASITA_PIN_WINDOW_OPENING="1" if variant == "opening" else "0",
                                   CASITA_PIN_WINDOW_GROUP="1" if variant in GROUPS else "0")
                        env.pop("CASITA_PIN_WINDOW_SLOW_MS", None)
                        if slow_ms is not None:
                            env["CASITA_PIN_WINDOW_SLOW_MS"] = str(slow_ms)
                        command = [str(binary), PROBE, "--exact", "--ignored", "--nocapture"]
                        timing = bench.measured_command(
                            bench.CommandSpec([command], work, env), work / "stdout", work / "stderr")
                        data = parse_sample((work / "stdout").read_text(), concurrency,
                                            variant, expected, small, eligible)
                        check_slow(data, slow_ms, files, concurrency)
                        # For a single walk page, at most one file per group
                        # can be last. Larger imports reset groups at page breaks.
                        if variant == "batch" and small == files and files < WALK_PAGE_ENTRIES:
                            groups = (files + concurrency - 1) // concurrency
                            if data["queue_waits"] < files - groups:
                                raise bench.BenchmarkError("small files bypassed queue batching")
                        identities[identity] = expected = data["root"], data["chunks"]
                        # GNU time can include RustFS. Read the importer HWM from the probe instead.
                        rss = data.pop("peak_rss_kib", None)
                        timing.pop("max_rss_bytes", None)
                        if rss is not None:
                            timing["max_rss_bytes"] = rss * 1024
                        scale = {"shape": kib} if isinstance(kib, str) else {"file_bytes": kib * 1024}
                        samples.append({
                            "operation": "s3-pin-window", "status": "ok", "implementation": "casita",
                            "repetition": repetition, "entries": files, **scale,
                            "concurrency": concurrency, "variant": variant, "root": data.pop("root"),
                            "metrics": data, **timing,
                        })
    result = {
        "result_schema": "casita.native-probes.v1", "schema_version": 1,
        "suite_id": "state-and-publication", "environment": environment,
        "configuration": {"files": args.files, "file_kib": args.file_kib,
                          "file_concurrency": args.file_concurrency, "variants": variants,
                          "slow_reader_ms": SLOW_READS, "queue_bound_ms": BOUND_MS,
                          "outliers_kib": OUTLIERS,
                          "batch_files": BATCH_FILES if args.batch_boundaries else [],
                          "window_ms": sorted(set(map(delay, variants))), "mixed_kib": MIXED_KIB,
                          "repetitions": args.repetitions},
        "samples": samples,
    }
    bench.write_atomic(args.output, json.dumps(result, indent=2) + "\n")
    return 0
