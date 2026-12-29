"""Compare two nar_associations binaries on independent, warmed stores."""

import argparse
from collections import defaultdict
import csv
import filecmp
import os
from pathlib import Path
from statistics import median
import subprocess
import tempfile


CASES = {
    "local-changed": (1536, 42001, 1048576),
    "local-warm": (1536,),
    "memory-changed": (1536, 65535, 65536, 65537, 1048576),
}
KEYS = {(name, size) for name, sizes in CASES.items() for size in sizes}
METRICS = ("wall_us", "cpu_us", "verification_us")


def samples(lines, variant):
    results = defaultdict(list)
    for line in lines:
        if not line.startswith("FILES "):
            continue
        _, name, size, count, wall, verify, passes, payload, cpu = line.split()
        n, size = int(count), int(size)
        assert n > 0 and (name, size) in KEYS
        warm = name == "local-warm"
        assert int(payload) == (0 if warm else n * size)
        assert int(passes) == (n if variant == "base" and not warm else 0)
        results[name, size].append([int(t) / (1000 * n) for t in (wall, cpu, verify)])
    assert results.keys() == KEYS
    for key, rows in results.items():
        # The fixture emits a line for every warmup and each of 12 samples.
        assert len(rows) >= 12
        yield key, [round(median(col), 3) for col in zip(*rows[-12:], strict=True)]


def run(binaries, output, rounds):
    if filecmp.cmp(*binaries.values(), shallow=False):
        raise ValueError("The two benchmark binaries are identical")
    with output.open("x", newline="") as stream, tempfile.TemporaryDirectory() as work:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(["round", "position", "variant", "case", "bytes", *METRICS,
                         "encoding_passes", "load1"])
        for i in range(1, rounds + 1):
            order = list(binaries) if i % 2 else list(reversed(binaries))
            for position, variant in enumerate(order, 1):
                load = round(os.getloadavg()[0], 2)
                print(i, variant, load, flush=True)
                env = dict(os.environ, CASITA_PROFILE_FILES="1", TMPDIR=work,
                           CRITERION_HOME=str(Path(work) / variant))
                env.pop("CASITA_TRACE_FILES", None)
                result = subprocess.run(
                    [binaries[variant], "--bench", "--noplot", "nar_filesystem_files"],
                    env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
                if result.returncode:
                    raise RuntimeError(result.stderr)
                for (case, size), times in samples(result.stderr.splitlines(), variant):
                    passes = int(variant == "base" and case != "local-warm")
                    writer.writerow([i, position, variant, case, size, *times, passes, load])
                stream.flush()


def summarize(output):
    data = {}
    with output.open() as stream:
        for row in csv.DictReader(stream):
            i = int(row["round"])
            side = row["variant"]
            key = row["case"], int(row["bytes"])
            assert side in ("base", "after") and key in KEYS
            assert int(row["position"]) == (1 if (side == "base") == bool(i % 2) else 2)
            assert float(row["encoding_passes"]) == int(side == "base" and key[0] != "local-warm")
            assert (i, side, key) not in data
            data[i, side, key] = row
    rounds = range(1, 1 + max(i for i, _, _ in data))
    assert len(data) == len(rounds) * 2 * len(KEYS)
    print("case bytes metric baseline candidate paired_saving wins pairs")
    for key in sorted(KEYS):
        for metric in METRICS:
            left, right = ([float(data[i, side, key][metric]) for i in rounds]
                           for side in ("base", "after"))
            saved = [a - b for a, b in zip(left, right, strict=True)]
            print(*key, metric, *(round(median(v), 3) for v in (left, right, saved)),
                  sum(v > 0 for v in saved), len(saved))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path)
    parser.add_argument("--binaries", type=Path, nargs=2, metavar=("BASE", "AFTER"))
    parser.add_argument("--rounds", default=8, type=int)
    args = parser.parse_args()
    if args.binaries:
        if args.rounds < 2 or args.rounds % 2:
            parser.error("Choose an even, positive number of rounds")
        run(dict(zip(("base", "after"), args.binaries, strict=True)), args.csv, args.rounds)
    summarize(args.csv)
