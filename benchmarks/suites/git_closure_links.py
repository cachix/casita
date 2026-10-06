"""Git closure writer rotation driven by wide trees of already stored blobs."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import pathlib
import subprocess

from benchmarks import cli
from benchmarks.suites import repository as common
from benchmarks.suites.git_ingest_scheduling import CARGO_ARGUMENTS
from benchmarks.suites.pack.catalog import parse_probe_binary

PROBE = "git::repository::closure_import::rotation_tests::benchmark_link_rotation"
SAMPLE = "git_link_sample "
WORKLOAD = ("trees", "links_per_tree", "link_limit")


def parse_samples(stdout, limit):
    expected = {(trees, width, limit) for width in (limit - 1, limit, limit + 1)
                for trees in (7, 8, 9)}
    rows = []
    for raw in stdout.splitlines():
        line = raw.removeprefix(f"test {PROBE} ... ")
        if not line.startswith(SAMPLE):
            continue
        try:
            row = json.loads(line.removeprefix(SAMPLE))
        except json.JSONDecodeError as error:
            raise common.BenchmarkError("invalid Git link sample") from error
        if (not isinstance(row, dict)
                or any(type(row.get(key)) is not int for key in (*WORKLOAD, "writer_rotations", "nanos"))
                or row["nanos"] <= 0):
            raise common.BenchmarkError("invalid Git link sample")
        case = tuple(row[key] for key in WORKLOAD)
        if case not in expected:
            raise common.BenchmarkError(f"unexpected or duplicate Git link case {case}")
        expected.remove(case)
        if row["writer_rotations"] != int(row["trees"] > 8 and row["links_per_tree"] >= limit):
            raise common.BenchmarkError(f"incorrect link-driven rotation count for {case}")
        rows.append(row)
    if expected or "test result: ok. 1 passed; 0 failed;" not in stdout:
        raise common.BenchmarkError("incomplete Git link matrix or failed correctness checks")
    return rows


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=("smoke", "standard"), default="standard")
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument("--probe-binary", type=pathlib.Path)
    parser.add_argument("--no-build", action="store_true")
    parser.add_argument("--output", type=pathlib.Path, required=True)
    args = parser.parse_args(argv)
    if args.repetitions < 1 or (args.no_build and args.probe_binary is None):
        parser.error("positive repetitions and a binary for --no-build are required")
    binary = args.probe_binary
    if binary is None:
        built = subprocess.run(["cargo", *CARGO_ARGUMENTS], cwd=cli.ROOT, capture_output=True, text=True)
        if built.returncode:
            raise common.BenchmarkError(built.stderr or built.stdout)
        binary = parse_probe_binary(built.stdout)
    binary = binary.resolve()
    with binary.open("rb") as handle:
        digest = hashlib.file_digest(handle, "sha256").hexdigest()
    limit = 64 if args.profile == "smoke" else 4096
    result = dict(schema_version=1, result_schema="casita.git-closure-links.v1",
                  suite_id="native-git", complete=False, environment=common.environment_metadata(cli.ROOT),
                  configuration=dict(profile=args.profile, repetitions=args.repetitions,
                                     link_limit=limit, concurrency=1, backend="memory"),
                  artifacts=[dict(path=str(binary), sha256=digest)], samples=[], processes=[])
    try:
        for repetition in range(args.repetitions):
            process = subprocess.run(
                [str(binary), PROBE, "--exact", "--ignored", "--nocapture"],
                env={**os.environ, "CASITA_GIT_LINK_LIMIT": str(limit)}, capture_output=True, text=True)
            result["processes"].append(dict(repetition=repetition, exit_code=process.returncode,
                                            stdout=process.stdout, stderr=process.stderr))
            if process.returncode:
                raise common.BenchmarkError(f"Git link probe failed: {process.stderr}")
            for row in parse_samples(process.stdout, limit):
                result["samples"].append(dict(status="ok", operation="cold-trees", variant="candidate",
                                              repetition=repetition, wall_seconds=row["nanos"] / 1e9, **row))
        result["complete"] = True
    except Exception as error:
        result["error"] = str(error)
        raise
    finally:
        common.write_atomic(args.output, json.dumps(result, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
