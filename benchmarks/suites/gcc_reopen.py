"""Measure local open and first reader CPU time on a closed Obrador GCC snapshot."""
from __future__ import annotations

import argparse
from contextlib import closing
import hashlib
import json
import math
import os
from pathlib import Path
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time

from benchmarks.suites.repository import BenchmarkError, write_atomic

COMPILER = "nix-path/1pin5ppvqb4k98yms7xw7xpwb88gilwh"
ORIGINAL_DATABASE = "b486ee1169a739408ca6c7249e6ace088bfdf7674466d28d006b3888cccd8ff4"
LEDGER = "casita.sqlite.online-pins"
PHASES = ("repository_open", "first_reader")


def roots(store):
    # Both the input and measured clones must be checkpointed before inspection.
    wal = store / "casita.sqlite-wal"
    if wal.exists() and wal.stat().st_size:
        raise BenchmarkError("expected a closed, checkpointed store with an empty WAL")
    uri = (store / "casita.sqlite").as_uri() + "?immutable=1"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        rows = db.execute("SELECT name, namespace, native_id FROM named_roots")
        return {name: (namespace, target) for name, namespace, target in rows}


def clone(source, destination, *, durable_only, sync=True):
    inputs = [source / "casita.sqlite", source / "blobs"] if durable_only else [f"{source}/."]
    subprocess.run(["cp", "-a", "--reflink=always", "--", *inputs, destination], check=True)
    if not sync:
        return
    # Otherwise the first reader can pay for flushing the copy's metadata.
    fd = os.open(destination, os.O_DIRECTORY | os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def idle_cpu():
    def ticks():
        return {int(row[0][3:]): list(map(int, row[1:9]))
                for row in map(str.split, Path("/proc/stat").read_text().splitlines())
                if row[0].startswith("cpu") and row[0][3:].isdigit()}

    allowed = os.sched_getaffinity(0)
    for _ in range(4):
        before = ticks()
        time.sleep(0.65)
        after = ticks()
        idle = {i: (after[i][3] - before[i][3]) / max(1, sum(after[i]) - sum(before[i]))
                for i in allowed}
        cpu = max(allowed, key=lambda i: idle[i] + 0.15 * idle.get(i ^ 1, 0))
        if idle[cpu] >= 0.9:
            break
    return cpu


def measure(binary, store, initialized, expected, cpu):
    ledger = store / LEDGER
    if ledger.exists() != initialized:
        raise BenchmarkError("unexpected ledger state before launch")
    output = subprocess.check_output(
        ["taskset", "-c", str(cpu), "env", "PATH=", binary, "--measure-gcc", store], text=True, timeout=40,
        cwd=store, env={**os.environ, "NIX_REMOTE": f"unix://{store}/absent.sock"})
    row = json.loads(output)
    if (row.get("scenario") != "gcc-reopen" or row.get("correctness") != "passed"
            or row.get("ledger_initialized") is not initialized
            or not ledger.is_file() or ledger.stat().st_size < 2**21
            or (store / ".casita-pressure-collection").exists() or roots(store) != expected):
        raise BenchmarkError("GCC reopen changed roots, ran collection or failed ledger checks")
    for phase in PHASES:
        for unit in ("seconds", "cpu_seconds"):
            value = row.get(f"{phase}_{unit}")
            if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
                raise BenchmarkError(f"invalid {phase} {unit}")
    return row


def samples(snapshot, binaries, repetitions, sync=True):
    expected = roots(snapshot)
    if COMPILER not in expected:
        raise BenchmarkError("expected a registered GCC 15.3.0 wrapper")
    with tempfile.TemporaryDirectory(dir=snapshot.parent) as temp:
        warm = Path(temp)
        clone(snapshot, warm, durable_only=True)
        measure(next(iter(binaries.values())), warm, False, expected, idle_cpu())
        for trial in range(1, repetitions + 1):
            order = 1 if trial % 2 else -1
            for initialized in (False, True)[::order]:
                cpu = idle_cpu()
                for variant, binary in list(binaries.items())[::order]:
                    with tempfile.TemporaryDirectory(dir=snapshot.parent) as work:
                        store = Path(work)
                        clone(warm if initialized else snapshot, store, durable_only=not initialized, sync=sync)
                        row = measure(binary, store, initialized, expected, cpu)
                        yield dict(row, trial=trial, variant=variant, logical_cpu=cpu,
                                   clone_synced=sync, roots=len(expected))


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument("--probe-binary", type=Path, required=True, help="retained_readers executable")
    parser.add_argument("--baseline-binary", type=Path, help="alternate paired runs with this executable")
    parser.add_argument("--require-original", action="store_true", help="require the PR #146 snapshot")
    parser.add_argument("--include-unsynced", action="store_true", help="also measure without clone directory sync")
    parser.add_argument("--repetitions", type=int, default=7)
    parser.add_argument("--output", type=Path, required=True)
    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    if sys.platform != "linux" or args.repetitions < 1 or args.output.exists():
        parser.error("requires Linux, positive repetitions and a fresh output file")
    binaries = {}
    if args.baseline_binary:
        binaries["baseline"] = args.baseline_binary.resolve()
    binaries["candidate"] = args.probe_binary.resolve()
    snapshot = args.snapshot.resolve()
    db, blobs = snapshot / "casita.sqlite", snapshot / "blobs"
    if not db.is_file() or db.is_symlink() or not blobs.is_dir() or blobs.is_symlink():
        raise BenchmarkError("expected a self-contained snapshot with casita.sqlite and blobs")
    with db.open("rb") as file:
        digest = hashlib.file_digest(file, "sha256").hexdigest()
    packs = sum(1 for path in (snapshot / "blobs/packs/b3").glob("*/*") if path.is_file())
    if not packs:
        raise BenchmarkError("snapshot has no packs")
    if args.require_original and (digest != ORIGINAL_DATABASE or packs != 769 or len(roots(snapshot)) != 440):
        raise BenchmarkError("expected the original 440-root, 769-pack GCC snapshot")
    rows, medians = [], []
    for sync in ([True, False] if args.include_unsynced else [True]):
        batch = list(samples(snapshot, binaries, args.repetitions, sync))
        rows.extend(batch)
        for variant in binaries:
            for initialized in (False, True):
                group = [r for r in batch if r["variant"] == variant and r["ledger_initialized"] == initialized]
                medians.append(dict(variant=variant, ledger_initialized=initialized, clone_synced=sync, **{
                    phase + "_cpu_ms": statistics.median(r[phase + "_cpu_seconds"] for r in group) * 1000
                    for phase in PHASES}))
    report = dict(schema_version=1, benchmark="gcc-reopen", snapshot=str(snapshot),
                  database_sha256=digest, packs=packs,
                  binaries={k: str(v) for k, v in binaries.items()}, samples=rows, medians=medians)
    write_atomic(args.output, json.dumps(report, indent=2) + "\n")
    print(json.dumps(medians))
    return 0
