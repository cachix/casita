"""Compare complete eager and on-demand population runs, including input creation."""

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


def pair(group, reverse=False, baseline="planned-all"):
    runs = group["samples"][::-1] if reverse else group["samples"]
    if [r["workload"][0] for r in runs] != [baseline, "lazy"]:
        raise ValueError("unexpected run order")
    if runs[0]["workload"][1:] != runs[1]["workload"][1:]:
        raise ValueError("mismatched workloads")
    commits = []
    for run in runs:
        raw = run["raw"]
        if run["status"] != "ok" or raw["correctness"] != "passed":
            raise ValueError("failed probe")
        commits.append([(r["operation"], r["records"]) for r in raw["samples"]
                        if r["operation"] in ("insert", "unchanged", "changed", "edit")])
    if not commits[0] or commits[0] != commits[1]:
        raise ValueError("mismatched commit boundaries")
    return [r["raw"] for r in runs]


def metrics(raw):
    phases = raw["population"]
    if [p["operation"] for p in phases] != ["insert", "unchanged", "changed"]:
        raise ValueError("incomplete population")
    return [
        (phases[0]["rss_planned_kib"] - phases[0]["rss_before_kib"]) / 1024,
        raw["peak_rss_kib"] / 1024,
        sum(p["cpu_ns"] for p in phases) / 1e6,
        sum(p["wall_ns"] for p in phases) / 1e6,
        sum(p["write_bytes"] for p in phases) / 2**20,
    ]


def main():
    data = load(Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).with_name("raw.json.gz"))
    print("records,bytes mode plan_RSS_delta_MiB peak_RSS_MiB CPU_ms wall_ms writes_MiB heap_MiB")
    for shape in ("2150,0", "10000,4096", "100000,256", "100000,1024"):
        runs = []
        for i in range(1, 4 if shape in ("2150,0", "100000,256") else 2):
            runs.append(pair(data[f"{shape}-{i}-forward"]))
            runs.append(pair(data[f"{shape}-{i}-reverse"], reverse=True))
        heaps = pair(data[f"{shape}-heap"])
        for index, name in enumerate(("planned-all", "lazy")):
            columns = zip(*(metrics(r[index]) for r in runs), strict=True)
            values = [statistics.median(c) for c in columns]
            values.append(heaps[index]["heap"]["peak_bytes"] / 2**20)
            print(shape, name, *(f"{v:.2f}" for v in values))

    print("100000,256 commit writes only (MiB)")
    forward = pair(data["order-forward"], baseline="cache")
    reverse = pair(data["order-reverse"], reverse=True, baseline="cache")
    for mode, runs in zip(("cache", "lazy"), zip(forward, reverse, strict=True), strict=True):
        writes = [sum(s["write_bytes"] for s in r["samples"]
                      if s["operation"] in ("insert", "unchanged", "changed")) for r in runs]
        print(mode, f"{statistics.median(writes) / 2**20:.2f}")


if __name__ == "__main__":
    main()
