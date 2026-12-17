"""Time closure verification and collection across a single directory's page boundary."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import pathlib
import random
import re
import subprocess
import tempfile

from benchmarks.suites import collection_phases, fsck, graph
from benchmarks.suites import repository as common
from benchmarks.suites.metadata_collection import positive_csv


PROFILES = {"smoke": [255, 256, 257], "standard": [255, 256, 257, 2048]}
SPILL_BYTES = 512 * 1024**2


def check_closure(stdout, target, objects):
    # The root has just one child, so CLI output stays constant as the child
    # directory grows. A missing/invalid closure also exits zero in object show.
    lines = stdout.splitlines()
    if (not lines or lines[0] != f"key {target}" or "links 1" not in lines
            or lines[-1] != f"closure Complete {{ objects: {objects} }}"):
        raise common.BenchmarkError(f"unexpected root or incomplete closure: {stdout}")


def check_collection(stdout, expectation):
    if not re.fullmatch(
        r"revision unchanged; removed 0 object record\(s\), 0 payload\(s\), 0 chunk\(s\)\n"
        r"traversal-spill-files-opened \d+; traversal-spill-peak-bytes \d+\n?",
        stdout.read_text(),
    ):
        raise common.BenchmarkError(f"collection changed the live graph: {stdout.read_text()}")
    return graph.spill_metrics(stdout, expectation)


def check_spill_path(command, repository, target, objects, expect_spill):
    # Object inspection exposes closure size but no spill counters. An untimed
    # one-byte budget must fail specifically on spill or verify fully in memory.
    probe = subprocess.run(command, capture_output=True, text=True)
    if expect_spill:
        if not probe.returncode or "spilled traversal state reached" not in probe.stderr:
            raise common.BenchmarkError(f"closure did not hit the spill budget: {probe.stderr}")
    elif probe.returncode:
        raise common.BenchmarkError(f"in-memory control failed: {probe.stderr}")
    else:
        check_closure(probe.stdout, target, objects)
    if graph.active_spill_files(repository):
        raise common.BenchmarkError("spill control left temporary files behind")


def run_fixture(args, work, links):
    repository = graph.setup(args.casita, work, links, branches=1)
    manifest = common.tree_manifest(work / "retained")
    roots = graph.command(args.casita, repository, "root", "ls")
    before = fsck.checked(roots)
    if before.split()[1:] != ["bench/retained"]:
        raise common.BenchmarkError("expected exactly one retained root")
    target = before.split()[0]
    objects = links + 2  # files, one wide directory and its one-link parent
    audit = fsck.fsck_command(args.casita, repository, objects + 1, SPILL_BYTES)
    revision = fsck.parse_fsck(fsck.checked(audit), objects)["revision"]
    fsck.audit_checkout(args.casita, repository, target, work / "before", manifest)
    stdout, stderr = work / "timed.stdout", work / "timed.stderr"
    for artifact in args.artifacts:
        for memory in args.memory_objects:
            control = graph.command(artifact["path"], repository, "--log-filter", "off",
                                    "--spill-memory-objects", str(memory), "--spill-bytes", "1",
                                    "object", "show", target)
            check_spill_path(control, repository, target, objects,
                             fsck.expects_spill(artifact, memory, objects))

    actions = {"collect": ["gc"]}
    if args.collection_phases:
        actions["collect-traced"] = ["gc"]
        if args.root_control:
            actions["root-ls"] = ["root", "ls"]
    else:
        actions = {"object-show": ["object", "show", target], **actions}
    samples = []
    for repetition in range(1, args.repetitions + 1):
        cases = [(memory, operation) for memory in args.memory_objects for operation in actions]
        random.Random(links + repetition).shuffle(cases)
        variants = args.artifacts if repetition % 2 else list(reversed(args.artifacts))
        for memory, operation in cases:
            for artifact in variants:
                expectation = "spill" if fsck.expects_spill(artifact, memory, objects) else "memory"
                logging = (["--log-filter", collection_phases.FILTER, "--log-format", "json"]
                           if operation == "collect-traced" else ["--log-filter", "off"])
                command = graph.command(artifact["path"], repository, *logging,
                                        "--spill-memory-objects", str(memory),
                                        "--spill-bytes", str(SPILL_BYTES), *actions[operation])
                timing = common.measured_command(
                    common.CommandSpec(steps=[command], cwd=work,
                                       env={**os.environ, "LC_ALL": "C", "TZ": "UTC"}),
                    stdout, stderr)
                if operation == "collect-traced":
                    finished_at = dt.datetime.now(dt.UTC)
                    timing["phase_seconds"] = collection_phases.parse_trace(
                        stderr.read_text(), timing["wall_seconds"], finished_at)
                metrics = {}
                if operation == "object-show":
                    check_closure(stdout.read_text(), target, objects)
                elif operation == "root-ls":
                    if stdout.read_text() != before:
                        raise common.BenchmarkError("root listing control returned a different root")
                else:
                    metrics = check_collection(stdout, expectation)
                if graph.active_spill_files(repository):
                    raise common.BenchmarkError(f"{operation} left temporary files behind")
                samples.append({
                    "status": "ok", "workload": "single-wide-directory",
                    "implementation": "casita", "variant": artifact["variant"],
                    "binary_sha256": artifact["sha256"], "operation": operation,
                    "repetition": repetition, "links": links, "objects": objects,
                    "cache_policy": "no-traversal" if operation == "root-ls" else expectation,
                    "spill_memory_objects": memory,
                    "spill_bytes_budget": SPILL_BYTES, "spill_cleanup": "ok",
                    "command": command, "stdout": stdout.read_text(), **timing, **metrics,
                })
    if fsck.checked(roots) != before:
        raise common.BenchmarkError("retained root changed")
    fsck.parse_fsck(fsck.checked(audit), objects, revision)
    fsck.audit_checkout(args.casita, repository, target, work / "after", manifest)
    return samples, {"links": links, "objects": objects, "root": target, "revision": revision,
                     "manifest_sha256": common.manifest_identity(manifest), "checkout": "ok"}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--casita", default="casita")
    parser.add_argument("--baseline-casita")
    fsck.add_spill_option(parser)
    parser.add_argument("--collection-phases", action="store_true",
                        help="pair untraced GC controls with JSON collection phase traces")
    parser.add_argument("--no-root-control", action="store_false", dest="root_control",
                        help="skip the root listing control in collection phase comparisons")
    parser.add_argument("--profile", choices=PROFILES, default="standard")
    parser.add_argument("--links", type=positive_csv)
    parser.add_argument("--memory-objects", type=positive_csv, default=[32, 250000])
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--output", type=pathlib.Path, required=True)
    args = parser.parse_args(argv)
    if args.repetitions < 1:
        parser.error("repetitions must be positive")
    args.artifacts = fsck.cli_artifacts(parser, args.baseline_casita, args.casita, args.baseline_spills_at_limit)
    args.casita = args.artifacts[-1]["path"]
    links = args.links or PROFILES[args.profile]
    suite = "collection-phases" if args.collection_phases else "graph-fanout"
    with tempfile.TemporaryDirectory(prefix="casita-fanout-") as directory:
        work = pathlib.Path(directory)
        result = {
            "schema_version": 1, "result_schema": f"casita.{suite}.v1",
            "suite_id": "graph-traversal", "profile": args.profile,
            "configuration": {"links": links, "memory_objects": args.memory_objects,
                              "repetitions": args.repetitions, "spill_bytes": SPILL_BYTES},
            "environment": common.environment_metadata(work), "artifacts": args.artifacts,
            "fixtures": [], "samples": [],
        }
        if args.collection_phases:
            result["configuration"]["root_control"] = args.root_control
        for count in links:
            print(f"{suite} links={count}", flush=True)
            samples, fixture = run_fixture(args, work / str(count), count)
            result["samples"].extend(samples)
            result["fixtures"].append(fixture)
        for artifact in args.artifacts:
            with open(artifact["path"], "rb") as handle:
                if hashlib.file_digest(handle, "sha256").hexdigest() != artifact["sha256"]:
                    raise common.BenchmarkError("Casita executable changed during measurement")
        common.write_atomic(args.output, json.dumps(result, indent=2) + "\n")
    print(f"wrote {args.output}")
    return 0
