"""Measure the first and subsequent collect calls on one open local repository."""

from __future__ import annotations

import argparse
import hashlib
import json
import pathlib
import random
import statistics
import tempfile

from benchmarks.suites import fsck, graph
from benchmarks.suites import repository as common
from benchmarks.suites.graph_fanout import PROFILES, SPILL_BYTES
from benchmarks.suites.metadata_collection import positive_csv


FIXED_LIMITS = [32, 250000]
LIMIT_OFFSETS = [-1, 0, 1]


def probe(binary, work, mode, *arguments):
    stdout = fsck.checked([binary, str(work), mode, *map(str, arguments)])
    if graph.active_spill_files(work / "repository"):
        raise common.BenchmarkError(f"{mode} left temporary spill files behind")
    try:
        result = json.loads(stdout)
    except json.JSONDecodeError as error:
        raise common.BenchmarkError(f"invalid {mode} output: {stdout}") from error
    if not isinstance(result, dict):
        raise common.BenchmarkError(f"invalid {mode} result")
    return result


def audit(binary, work, mode, manifest, objects):
    result = probe(binary, work, mode)
    if (not result.get("root") or not result.get("revision") or result.get("roots") != 1
            or result.get("objects") != objects or result.get("payloads") != objects):
        raise common.BenchmarkError(f"unexpected {mode} graph: {result}")
    common.assert_manifest(work / mode, manifest)
    return result


def batch_samples(result, fixture, memory, iterations, *, artifact=None, profile_spill=False):
    passes = result.get("passes")
    if (result.get("memory_objects") != memory or result.get("root") != fixture["root"]
            or result.get("revision") != fixture["revision"]
            or not isinstance(passes, list) or len(passes) != iterations + 1):
        raise common.BenchmarkError("unexpected collection fixture, limit or pass count")
    spill = fsck.expects_spill(artifact or {}, memory, fixture["objects"])
    for row in passes:
        if (not isinstance(row, dict) or type(row.get("nanos")) is not int or row["nanos"] <= 0):
            raise common.BenchmarkError(f"invalid collection duration: {row}")
        for key in ("spill_files_opened", "spill_peak_bytes"):
            if type(row.get(key)) is not int or row[key] < 0 or (row[key] > 0) != spill:
                raise common.BenchmarkError(f"unexpected collection spill: {row}")
        if row["spill_peak_bytes"] > SPILL_BYTES:
            raise common.BenchmarkError("collection exceeded spill budget")
        phases = row.get("spill_ns")
        if profile_spill:
            if (not isinstance(phases, dict) or set(phases) != {"open", "read", "write"}
                    or any(type(ns) is not int or ns < 0 or bool(ns) != spill
                           for ns in phases.values())
                    or sum(phases.values()) > row["nanos"]):
                raise common.BenchmarkError(f"invalid spill timings: {row}")
        elif "spill_ns" in row:
            raise common.BenchmarkError("unexpected profiling in untraced control")

    # Give each open handle equal weight and retain the sequence for drift analysis.
    samples = []
    for operation, rows in (("collect-first", passes[:1]), ("collect-reused", passes[1:])):
        sample = {
            "operation": operation, "passes": rows,
            "wall_seconds": statistics.median(row["nanos"] for row in rows) / 1e9,
            "spill_files_opened": statistics.median(row["spill_files_opened"] for row in rows),
            "spill_peak_bytes": statistics.median(row["spill_peak_bytes"] for row in rows),
            "cache_policy": "spill" if spill else "memory", "spill_cleanup": "ok",
            "spill_memory_objects": memory, "spill_bytes_budget": SPILL_BYTES,
        }
        if profile_spill:
            sample["operation"] += "-profiled"
            sample["phase_seconds"] = {
                f"spill_{phase}": statistics.median(row["spill_ns"][phase] for row in rows) / 1e9
                for phase in ("open", "read", "write")
            }
        samples.append(sample)
    return samples


def memory_limits(objects):
    # Exercise overflow, exact fit and a spare slot in every fixture.
    return sorted(set(FIXED_LIMITS).union(objects + offset for offset in LIMIT_OFFSETS))


def run_fixture(args, work, links):
    graph.source_tree(work / "retained", links, "retained", branches=1)
    manifest = common.tree_manifest(work / "retained")
    candidate = args.artifacts[-1]["path"]
    objects = links + 2
    fixture = audit(candidate, work, "seed", manifest, objects)
    samples = []
    for repetition in range(1, args.repetitions + 1):
        limits = args.memory_objects.copy() if args.memory_objects else memory_limits(objects)
        random.Random(links + repetition).shuffle(limits)
        variants = args.artifacts if repetition % 2 else args.artifacts[::-1]
        for memory in limits:
            for artifact in variants:
                mode = "profile" if args.profile_spill else "collect"
                result = probe(artifact["path"], work, mode, memory, args.iterations)
                for sample in batch_samples(result, fixture, memory, args.iterations,
                                            artifact=artifact, profile_spill=args.profile_spill):
                    samples.append({
                        "status": "ok", "workload": "single-wide-directory",
                        "implementation": "casita", "variant": artifact["variant"],
                        "binary_sha256": artifact["sha256"], "repetition": repetition,
                        "links": links, "objects": objects, **sample,
                    })
    if audit(candidate, work, "audit", manifest, objects) != fixture:
        raise common.BenchmarkError("collection changed the retained graph")
    return samples, {**fixture, "links": links, "checkout": "ok",
                     "manifest_sha256": common.manifest_identity(manifest)}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--probe-binary", required=True, help="path to the collection_reuse example")
    parser.add_argument("--baseline-binary")
    fsck.add_spill_option(parser)
    parser.add_argument("--profile-spill", action="store_true",
                        help="time database open, read and write calls during collection")
    parser.add_argument("--profile", choices=PROFILES, default="standard")
    parser.add_argument("--links", type=positive_csv)
    parser.add_argument("--memory-objects", type=positive_csv,
                        help="replace the default 32, N-1, N, N+1, 250000 limits for N objects")
    parser.add_argument("--repetitions", type=int, default=3, help="independent handles per case")
    parser.add_argument("--iterations", type=int, help="calls after the first on each handle")
    parser.add_argument("--output", type=pathlib.Path, required=True)
    args = parser.parse_args(argv)
    if args.iterations is None:
        args.iterations = 3 if args.profile == "smoke" else 10
    if min(args.repetitions, args.iterations) < 1:
        parser.error("repetitions and iterations must be positive")
    args.artifacts = fsck.cli_artifacts(parser, args.baseline_binary, args.probe_binary,
                                        args.baseline_spills_at_limit)
    links = args.links or PROFILES[args.profile]
    suite = "spill-phases" if args.profile_spill else "collection-reuse"
    with tempfile.TemporaryDirectory(prefix="casita-collection-reuse-") as directory:
        work = pathlib.Path(directory)
        result = {
            "schema_version": 1, "result_schema": f"casita.{suite}.v1",
            "suite_id": "graph-traversal", "profile": args.profile,
            "configuration": {"links": links, "memory_objects": args.memory_objects,
                              "limit_offsets": None if args.memory_objects else LIMIT_OFFSETS,
                              "fixed_limits": [] if args.memory_objects else FIXED_LIMITS,
                              "repetitions": args.repetitions, "iterations": args.iterations,
                              "spill_bytes": SPILL_BYTES},
            "environment": common.environment_metadata(work), "artifacts": args.artifacts,
            "fixtures": [], "samples": [],
        }
        for count in links:
            print(f"{suite} links={count}", flush=True)
            samples, fixture = run_fixture(args, work / str(count), count)
            result["samples"].extend(samples)
            result["fixtures"].append(fixture)
        for artifact in args.artifacts:
            with open(artifact["path"], "rb") as handle:
                if hashlib.file_digest(handle, "sha256").hexdigest() != artifact["sha256"]:
                    raise common.BenchmarkError("collection probe changed during measurement")
        common.write_atomic(args.output, json.dumps(result, indent=2) + "\n")
    print(f"wrote {args.output}")
    return 0
