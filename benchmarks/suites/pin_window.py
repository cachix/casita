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


def order(repetition):
    # Rotate first position across repetitions so the control is not always first.
    start = (repetition - 1) % len(WINDOWS)
    return WINDOWS[start:] + WINDOWS[:start]


def parse_sample(output, concurrency, window, expected):
    lines = [line.removeprefix("pin_window ") for line in output.splitlines()
             if line.startswith("pin_window ")]
    if len(lines) != 1 or "test result: ok. 1 passed;" not in output:
        raise bench.BenchmarkError("expected one successful s3-pin-window probe")
    try:
        data = json.loads(lines[0])
    except json.JSONDecodeError as error:
        raise bench.BenchmarkError("malformed pin probe output") from error
    counts = ("window_ms", "file_concurrency", "pin_gets", "pin_puts", "import_nanos",
              "chunk_batches", "chunks", "waits")
    if not isinstance(data, dict) or any(type(data.get(key)) is not int for key in counts):
        raise bench.BenchmarkError("missing or malformed pin counters")
    if (data["window_ms"], data["file_concurrency"]) != (window, concurrency):
        raise bench.BenchmarkError("unexpected pin window or file concurrency")
    identity = (data.get("root"), data["chunks"])
    if not identity[0] or (expected is not None and identity != expected):
        raise bench.BenchmarkError(
            f"import root or chunk count changed across runs: expected {expected}, got {identity}")
    if not (data["pin_gets"] == 1 and data["import_nanos"] > 0
            and 0 < data["chunk_batches"] <= data["chunks"]
            and data["chunk_batches"] < data["pin_puts"]
            and 0 <= data["waits"] <= data["chunk_batches"]
            and (window or data["waits"] == 0)):
        raise bench.BenchmarkError("invalid pin admission counts")
    return data


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--files", type=int, default=128)
    parser.add_argument("--file-kib", type=unique_positive_csv, default=[8, 127, 128, 129, 1024])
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
    samples = []
    with tempfile.TemporaryDirectory(prefix="casita-pin-window-") as temp:
        work = pathlib.Path(temp)
        environment = bench.environment_metadata(work)
        for kib in args.file_kib:
            source = work / f"source-{kib}"
            generate_files(source, args.files, kib * 1024)
            expected = None
            for concurrency in args.file_concurrency:
                for repetition in range(1, args.repetitions + 1):
                    for window in order(repetition):
                        print(f"{kib} KiB concurrency={concurrency} repetition={repetition} "
                              f"window={window}ms", flush=True)
                        env = dict(os.environ, CASITA_PIN_WINDOW_SOURCE=str(source),
                                   CASITA_PIN_WINDOW_FILES=str(concurrency),
                                   CASITA_PIN_WINDOW_MS=str(window))
                        command = [str(binary), PROBE, "--exact", "--ignored", "--nocapture"]
                        timing = bench.measured_command(
                            bench.CommandSpec([command], work, env), work / "stdout", work / "stderr")
                        data = parse_sample((work / "stdout").read_text(), concurrency, window, expected)
                        expected = data["root"], data["chunks"]
                        # GNU time can include RustFS. Read the importer HWM from the probe instead.
                        rss = data.pop("peak_rss_kib", None)
                        timing.pop("max_rss_bytes", None)
                        if rss is not None:
                            timing["max_rss_bytes"] = rss * 1024
                        samples.append({
                            "operation": "s3-pin-window", "status": "ok", "implementation": "casita",
                            "repetition": repetition, "entries": args.files, "file_bytes": kib * 1024,
                            "concurrency": concurrency, "variant": f"{window}ms", "root": data.pop("root"),
                            "metrics": data, **timing,
                        })
    result = {
        "result_schema": "casita.native-probes.v1", "schema_version": 1,
        "suite_id": "state-and-publication", "environment": environment,
        "configuration": {"files": args.files, "file_kib": args.file_kib,
                          "file_concurrency": args.file_concurrency, "window_ms": WINDOWS,
                          "repetitions": args.repetitions},
        "samples": samples,
    }
    bench.write_atomic(args.output, json.dumps(result, indent=2) + "\n")
    return 0
