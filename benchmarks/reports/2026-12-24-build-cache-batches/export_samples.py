"""Export one row per measured schedule, with cumulative times in nanoseconds."""

import csv
import json
from pathlib import Path
import sys


def rows(report):
    filesystem = report["environment"]["filesystem"].split()[0]
    for sample in report["samples"]:
        for label, intervals in sample["recovery"].items():
            _, count, iteration = label.split("_")
            iteration = int(iteration[1:])
            schedules = ["doubling", "paired"]
            if iteration % 2:
                schedules.reverse()
            for order, schedule in enumerate(schedules, 1):
                points = [interval[schedule] for interval in intervals]
                times = {f"through_{p['released']}_ns": p["elapsed_nanos"] for p in points}
                assert len(times) == points[-1]["vacuums"]
                yield dict(filesystem=filesystem, names=int(count), repetition=sample["repetition"],
                           iteration=iteration, order=order, schedule=schedule, **times)


if __name__ == "__main__":
    data = [row for path in sys.argv[1:] for row in rows(json.loads(Path(path).read_text()))]
    fields = ["filesystem", "names", "repetition", "iteration", "order", "schedule"]
    times = set().union(*data) - set(fields)
    fields.extend(sorted(times, key=lambda key: int(key.split("_")[1])))
    writer = csv.DictWriter(sys.stdout, fieldnames=fields, lineterminator="\n")
    writer.writeheader()
    writer.writerows(data)
