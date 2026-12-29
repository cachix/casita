"""Summarize archived local-cache runs or the directory written by run.sh."""

import gzip
import json
import statistics
import sys
from pathlib import Path


def load(path):
    if path.is_dir():
        return {p.stem: json.loads(p.read_bytes()) for p in path.glob("*.json")}
    with gzip.open(path) as f:
        return json.load(f)


def compare(label, baseline, candidate):
    old, new = map(statistics.median, (baseline, candidate))
    wins = sum(b < a for a, b in zip(baseline, candidate, strict=True))
    print(f"{label:24} {old:10.3f} {new:10.3f} {(new/old-1):+7.1%} {wins}/{len(candidate)}")


def lookup(runs):
    print("Direct CPU ms per 2,048 keys, left versus cross")
    for width in (16, 32, 64):
        for op in ("miss", "mixed", "hit"):
            values = {}
            for shape in ("left", "cross", "union"):
                values[shape] = [s["execute_cpu_ns"] / 1e6 for run in runs
                                 for s in run["raw"]["samples"]
                                 if s["width"] == width and s["operation"] == f"{shape}-{op}"]
            compare(f"{width} {op}", values["left"], values["cross"])
            print(f"  UNION ALL {statistics.median(values['union']):.3f}")
    compare("Transaction CPU us", *(
        [s["execute_cpu_ns"] / s["transactions"] / 1000 for run in runs
         for s in run["raw"]["transactions"] if s["cached"] == cached]
        for cached in (False, True)))


def repository(name, runs):
    print(name, "baseline candidate change lower-pairs")
    pairs = [sorted((run for run in runs if run["variant"] == variant),
                    key=lambda run: run["repetition"]) for variant in ("baseline", "candidate")]
    for a, b in zip(*pairs, strict=True):
        if (a["repetition"], a["workload"]) != (b["repetition"], b["workload"]):
            raise ValueError("unmatched runs")

    def report(label, measure):
        compare(label, *([measure(run["raw"]) for run in group] for group in pairs))

    if name == "allocations":
        report("malloc + calloc + realloc", lambda raw: sum(raw["heap"][k]
               for k in ("malloc", "calloc", "realloc")))
        report("allocated MiB", lambda raw: raw["heap"]["bytes"] / 2**20)
    elif name == "sync":
        report("sync count", lambda raw: len(raw["syncs"]))
        report("sync ms", lambda raw: sum(s[-1] for s in raw["syncs"]) / 1e6)
    else:
        for width in (15, 16, 17, 31, 32, 33, 64, 256, 1024):
            for op in ("miss", "mixed", "hit", "snapshot", "empty", "restart"):
                if op in ("empty", "restart") and width != 64:
                    continue
                for field in ("cpu_ns", "wall_ns"):
                    report(f"{width} {op} {field[:-3]} ms", lambda raw: next(
                        s[field] / 1e6 for s in raw["samples"]
                        if s.get("width") == width and s["operation"] == op))
        for op in ("empty", "miss", "mixed", "hit"):
            for percentile in (50, 95):
                compare(f"{op} p{percentile} us", *(
                    [s[f"p{percentile}_ns"] / 1000 for run in group for s in run["operations"]
                     if s["width"] == 64 and s["operation"] == op] for group in pairs))
        report("bulk write CPU ms", lambda raw: sum(s["cpu_ns"] for s in raw["samples"]
               if s["operation"] in ("insert", "unchanged", "changed")) / 1e6)
        report("bulk output MiB", lambda raw: sum(s["write_bytes"] for s in raw["samples"]
               if s["operation"] in ("insert", "unchanged", "changed")) / 2**20)
        report("flush ms", lambda raw: next(s["wall_ns"] / 1e6 for s in raw["samples"]
               if s["operation"] == "flush"))
        report("peak RSS MiB", lambda raw: raw["peak_rss_kib"] / 1024)


if __name__ == "__main__":
    data = load(Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).with_name("raw.json.gz"))
    for name in ("lookup", "evaluator", "allocations", "sync", "pressure", "repeat", "quiet"):
        runs = data[name]["samples"]
        loads = [s["load"][0] for s in runs]
        print(f"{name} one-minute load {min(loads):.1f} to {max(loads):.1f}")
        if name == "lookup":
            lookup(runs)
        else:
            repository(name, runs)
