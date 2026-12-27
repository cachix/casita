"""Measure staging pin batching without increasing the number of open files."""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import tempfile

from benchmarks.suites import repository as bench
from benchmarks.suites.pack.catalog import build_probe_binary
from benchmarks.suites.pack.gc import generate_files, unique_positive_csv

PROBE = "metadata::s3wal::tests::benchmark_pin_window"
WINDOWS = (0, 1, 4)
TIMERS = tuple(f"{ms}ms" for ms in WINDOWS)
GROUPS = ("grouped", "opening")
COMPARISONS = {
    "all": (*TIMERS, *GROUPS, "reuse"),
    "timers": TIMERS,
    "grouped": ("0ms", "grouped"),
    "opening": ("0ms", *GROUPS),
    "packs": ("0ms", "reuse"),
}
SIZES = (8, 15, 16, 17, 127, 128, 129, 511, 512, 513, 1024)
MIXED_KIB = (8, 127, 128, 129, 1024)


def file_sizes(value):
    return ["mixed"] if value == "mixed" else unique_positive_csv(value)


def fixture(source, files, kib):
    if kib != "mixed":
        generate_files(source, files, kib * 1024)
        return files if kib < 128 else 0
    source.mkdir()
    small = 0
    for i in range(files):
        size = MIXED_KIB[i % len(MIXED_KIB)]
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


def parse_sample(output, concurrency, variant, expected, small):
    window = delay(variant)
    grouped = variant in GROUPS
    opening = variant == "opening"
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
              "eof_waits", "pack_puts")
    if not isinstance(data, dict) or any(type(data.get(key)) is not int for key in counts):
        raise bench.BenchmarkError("missing or malformed pin counters")
    if (data["window_ms"], data["file_concurrency"]) != (window, concurrency):
        raise bench.BenchmarkError("unexpected pin window or file concurrency")
    valid_packs = data["pack_puts"] == 0 if reuse else data["pack_puts"] > 0
    if data.get("reuse") is not reuse or not valid_packs:
        raise bench.BenchmarkError("unexpected pack upload count or reuse mode")
    readers = small if grouped else 0
    # The last open can turn out to be a streaming file and release every small reader.
    max_waits = readers if opening else max(0, readers - 1)
    if (data.get("grouped") is not grouped or data.get("opening") is not opening
            or data["small_readers"] != readers or not 0 <= data["eof_waits"] <= max_waits
            or (concurrency == 1 and data["eof_waits"])):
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


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--files", type=int, default=128)
    parser.add_argument("--file-kib", type=file_sizes, default=[*SIZES, "mixed"],
                        help="positive KiB sizes, comma-separated, or mixed for a repeating size mix")
    parser.add_argument("--compare", choices=COMPARISONS, default="all")
    parser.add_argument("--file-concurrency", type=unique_positive_csv, default=[1, 16])
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--probe-binary", type=pathlib.Path)
    parser.add_argument("--output", type=pathlib.Path, required=True)
    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    if min(args.files, args.repetitions) < 1:
        parser.error("positive files and repetitions required")
    binary = (args.probe_binary or build_probe_binary()).resolve()
    variants = COMPARISONS[args.compare]
    samples = []
    with tempfile.TemporaryDirectory(prefix="casita-pin-window-") as temp:
        work = pathlib.Path(temp)
        environment = bench.environment_metadata(work)
        for kib in args.file_kib:
            source = work / f"source-{kib}"
            small = fixture(source, args.files, kib)
            expected = None
            for concurrency in args.file_concurrency:
                for repetition in range(1, args.repetitions + 1):
                    for variant in order(repetition, variants):
                        print(f"{kib} KiB concurrency={concurrency} repetition={repetition} "
                              f"variant={variant}", flush=True)
                        env = dict(os.environ, CASITA_PIN_WINDOW_SOURCE=str(source),
                                   CASITA_PIN_WINDOW_FILES=str(concurrency),
                                   CASITA_PIN_WINDOW_MS=str(delay(variant)),
                                   CASITA_PIN_WINDOW_REUSE="1" if variant == "reuse" else "0",
                                   CASITA_PIN_WINDOW_OPENING="1" if variant == "opening" else "0",
                                   CASITA_PIN_WINDOW_GROUP="1" if variant in GROUPS else "0")
                        command = [str(binary), PROBE, "--exact", "--ignored", "--nocapture"]
                        timing = bench.measured_command(
                            bench.CommandSpec([command], work, env), work / "stdout", work / "stderr")
                        data = parse_sample((work / "stdout").read_text(), concurrency,
                                            variant, expected, small)
                        expected = data["root"], data["chunks"]
                        # GNU time can include RustFS. Read the importer HWM from the probe instead.
                        rss = data.pop("peak_rss_kib", None)
                        timing.pop("max_rss_bytes", None)
                        if rss is not None:
                            timing["max_rss_bytes"] = rss * 1024
                        scale = {"shape": "mixed"} if kib == "mixed" else {"file_bytes": kib * 1024}
                        samples.append({
                            "operation": "s3-pin-window", "status": "ok", "implementation": "casita",
                            "repetition": repetition, "entries": args.files, **scale,
                            "concurrency": concurrency, "variant": variant, "root": data.pop("root"),
                            "metrics": data, **timing,
                        })
    result = {
        "result_schema": "casita.native-probes.v1", "schema_version": 1,
        "suite_id": "state-and-publication", "environment": environment,
        "configuration": {"files": args.files, "file_kib": args.file_kib,
                          "file_concurrency": args.file_concurrency, "variants": variants,
                          "window_ms": sorted(set(map(delay, variants))), "mixed_kib": MIXED_KIB,
                          "repetitions": args.repetitions},
        "samples": samples,
    }
    bench.write_atomic(args.output, json.dumps(result, indent=2) + "\n")
    return 0
