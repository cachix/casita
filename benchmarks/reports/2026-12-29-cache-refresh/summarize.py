"""Summarize paired release runs from run.sh or the archived samples."""

import gzip
import json
import math
import statistics
import sys
from pathlib import Path


def load(path):
    if path.is_dir():
        return {p.stem: json.loads(p.read_bytes()) for p in sorted(path.glob("*.json"))}
    with gzip.open(path) as f:
        return json.load(f)


def phase(run, operation):
    return [s for s in run["raw"]["samples"] if s["operation"] == operation]


def summarize(runs, operation):
    rows = [phase(run, operation) for run in runs]
    times = sorted(s["wall_ns"] / 1e6 for batch in rows for s in batch)
    if not times:
        return
    print(f"  {operation} ({len(times)} calls)")
    for field, scale, unit in (("cpu_ns", 1e6, "CPU ms"), ("wall_ns", 1e6, "wall ms"),
                               ("queue_ns", 1e6, "runnable ms"), ("write_bytes", 2**20, "written MiB")):
        if any(s[field] is None for batch in rows for s in batch):
            print(f"    {unit} unavailable", end="")
            continue
        totals = [sum(s[field] for s in batch) / scale for batch in rows]
        print(f"    {unit} {statistics.median(totals):.3f}", end="")
    print()
    for p, minimum in ((50, 2), (95, 20), (99, 100)):
        if len(times) >= minimum:
            print(f"    p{p} {times[math.ceil(p * len(times) / 100) - 1]:.3f}", end="")
    print(f"    max {times[-1]:.3f} ms")
    if operation not in ("writer", "flush", "close"):
        records = sum(s["records"] for s in rows[0])
        wall = statistics.median(sum(s["wall_ns"] for s in batch) for batch in rows)
        wal = statistics.median(max(s["wal_bytes"] for s in batch) for batch in rows)
        print(f"    {records * 1e9 / wall:.0f} records/s    peak sampled WAL {wal / 2**20:.3f} MiB")
    flushes = [phase(run, "flush-" + operation) for run in runs]
    if flushes[0]:
        total = [sum(s["wall_ns"] for s in batch + flush) / 1e6
                 for batch, flush in zip(rows, flushes, strict=True)]
        print(f"    flush {statistics.median(f[0]['wall_ns'] for f in flushes) / 1e6:.3f} ms"
              f"    wall including flush {statistics.median(total):.3f} ms")
    for run, batch in zip(runs, rows, strict=True):
        if "syncs" not in run["raw"]:
            continue
        calls = [call for call in run["raw"]["syncs"]
                 if any(s["start_unix_ns"] <= call[0] < s["start_unix_ns"] + s["wall_ns"] for s in batch)]
        for file in ("casita.sqlite-wal", "casita.sqlite", "other"):
            durations = [ns / 1e6 for _, _, kind, ns in calls if kind == file]
            if durations:
                print(f"    {file} {len(durations)} syncs, {sum(durations):.3f} ms, max {max(durations):.3f} ms")
        for s in batch:
            if s["wall_ns"] >= 1e9:
                syncs = [(kind, ns / 1e6) for start, _, kind, ns in calls
                         if s["start_unix_ns"] <= start < s["start_unix_ns"] + s["wall_ns"]]
                print(f"    long commit {s['wall_ns'] / 1e6:.3f} ms with syncs {syncs}")


def show(name, samples):
    if name == "boundaries":
        for row in samples[0]["raw"]["boundaries"]:
            print("pages, precommit frames, final frames, automatic checkpoint",
                  row["pages"], row["spilled"], row["frames"], row["automatic"])
        return
    for case in sorted({tuple(s["workload"]) for s in samples}):
        rows = [s for s in samples if tuple(s["workload"]) == case]
        loads = [s["load"][0] for s in rows]
        print(name, case, f"load {min(loads):.1f} to {max(loads):.1f}")
        groups = [sorted((s for s in rows if s["variant"] == v), key=lambda s: s["repetition"])
                  for v in ("baseline", "candidate")]
        for old, new in zip(*groups, strict=True):
            if old["repetition"] != new["repetition"]:
                raise ValueError("unmatched runs")
        for runs in groups:
            print(runs[0]["variant"], len(runs), "runs",
                  f'median peak RSS {statistics.median(r["raw"]["peak_rss_kib"] for r in runs) / 1024:.2f} MiB')
            if name == "allocations":
                heaps = [r["raw"]["heap"] for r in runs]
                print("    calls", statistics.median(sum(h[k] for k in ("malloc", "calloc", "realloc"))
                                                     for h in heaps))
                print("    allocated bytes", statistics.median(h["bytes"] for h in heaps))
                continue
            for operation in ("insert", "unchanged", "changed", "edit", "writer", "close", "flush"):
                summarize(runs, operation)
            if phase(runs[0], "changed"):
                include = {"unchanged", "changed", "edit", "flush", "flush-unchanged", "flush-changed"}
                for field, scale, unit in (("wall_ns", 1e6, "ms"), ("write_bytes", 2**20, "MiB")):
                    totals = [sum(s[field] for s in r["raw"]["samples"] if s["operation"] in include)
                              for r in runs]
                    print(f"    replacements, edits and flushes {statistics.median(totals) / scale:.3f} {unit}")


if __name__ == "__main__":
    data = load(Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).with_name("raw.json.gz"))
    for name in sorted(data):
        show(name, data[name]["samples"])
