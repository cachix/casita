"""Flatten validated build-cache-vacuum JSON reports to one CSV row per window."""

import csv
import json
from pathlib import Path
import re
import sys


def ns(seconds):
    return round(seconds * 1_000_000_000)


def timings(window):
    batches = window.get("batches", [window])
    yield "vacuums", len(batches)
    yield "first_eight_vacuums_ns", sum(ns(b["seconds"]) for b in window.get("batches", [])[:8])
    yield "prunes", sum(batch["pruned"] for batch in batches)
    yield "wall_ns", ns(window["seconds"])
    yield "scan_ns", ns(window.get("scan_seconds", 0))
    yield "release_ns", sum(ns(batch.get("release_seconds", 0)) for batch in batches)
    yield "vacuum_ns", sum(ns(batch["seconds"]) for batch in batches)
    for phase in batches[0]["phases"]:
        yield phase + "_ns", sum(ns(batch["phases"][phase]) for batch in batches)
    for name in ("other", "prune_db_retained", "finish_deletions"):
        yield name + "_ns", sum(ns(batch[name + "_seconds"]) for batch in batches)
    packs = [batch["compaction"] for batch in batches]
    yield "compact_pack_calls", sum(pack.get("compact_pack", {}).get("calls", 0) for pack in packs)
    for phase in ("compact_pack", "compact_pack_replacement_write", "compact_pack_marker_write",
                  "compact_pack_copy", "compact_pack_seal"):
        yield phase + "_busy_ns", sum(ns(pack.get(phase, {}).get("busy_seconds", 0)) for pack in packs)
    sync = window["pin_ledger"]["journal_append_sync"]
    yield "journal_sync_calls", sync["count"]
    yield "journal_sync_ns", ns(sync["seconds"])


def rows(report):
    filesystem = report["environment"]["filesystem"].split()[0]
    for sample in report["samples"]:
        for label, case in sample["profiles"].items():
            names, hold, iteration = re.fullmatch(r"cache_(\d+)_(snapshot|selected)_i(\d+)", label).groups()
            first = (int(iteration) % 2 == 0) == (hold == "snapshot")
            for stage in ("pressure", "cleanup"):
                narrow = sample["metrics"].get(label + "_narrow_nanos") if stage == "pressure" else None
                yield dict(filesystem=filesystem, repetition=sample["repetition"],
                           iteration=iteration, names=names, order=1 if first else 2,
                           hold=hold, stage=stage, narrow_ns=narrow, **dict(timings(case[stage])))


if __name__ == "__main__":
    data = [row for path in sys.argv[1:] for row in rows(json.loads(Path(path).read_text()))]
    writer = csv.DictWriter(sys.stdout, fieldnames=data[0], lineterminator="\n")
    writer.writeheader()
    writer.writerows(data)
