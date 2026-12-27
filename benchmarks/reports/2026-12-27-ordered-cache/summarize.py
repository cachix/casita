"""Print medians from the archived samples or a new run.sh output directory."""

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


def measure(run):
    phases = ("insert", "unchanged", "changed")
    rows = run["raw"]["samples"]
    bulk = [r for r in rows if r["operation"] in (*phases, "plan")]
    writes = [sum(r["write_bytes"] for r in bulk if r["operation"] == op) / 2**20
              for op in phases]
    return [
        *writes,
        sum(r["write_bytes"] for r in bulk) / 2**20,
        sum(r["cpu_ns"] for r in bulk) / 1e6,
        sum(r["wall_ns"] for r in bulk) / 1e6,
        run["raw"]["peak_rss_kib"] / 1024,
        sum(r["write_bytes"] for r in rows if r["operation"] == "edit") / 2**20,
    ]


def main():
    data = load(Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).with_name("raw.json.gz"))
    print("records mode insert_MiB unchanged_MiB changed_MiB bulk_MiB CPU_ms wall_ms peak_MiB edit_MiB")
    for n in (2150, 10000, 100000):
        groups = [str(n)]
        if n == 2150:
            groups.extend(f"2150-{i}" for i in range(2, 6))
        runs = []
        for group in groups:
            runs.append(data[f"{group}-forward"]["samples"])
            runs.append(data[f"{group}-reverse"]["samples"][::-1])
        for series in zip(*runs, strict=True):
            if any(row["workload"] != series[0]["workload"] for row in series):
                raise ValueError("unmatched runs")
            values = [statistics.median(column) for column in zip(*map(measure, series), strict=True)]
            print(n, series[0]["workload"][0], *(f"{value:.2f}" for value in values))


if __name__ == "__main__":
    main()
