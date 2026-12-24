"""Decode the serial pressure loop and its separate post-checkout vacuum."""

import json
import math
from collections import Counter

from benchmarks.suites.held_catalog_gc import compaction_summary
from benchmarks.suites.repository import BenchmarkError


# These phases are serial. physical_plan wraps both marks and finish_deletions
# wraps concurrent compactions. Report these nested intervals separately.
VACUUM_PHASES = (
    "collector_admission", "logical_mark", "physical_mark", "prune_total",
    "sweep_payloads", "catalog_commit", "finish_payload_collection",
    "reclaim_payload_metadata", "finish_sweep_claims",
)


def vacuum(phases, seconds):
    """Report one vacuum, keeping nested diagnostics out of the wall-time sum."""
    calls = Counter(event["phase"] for event in phases)
    required = (*VACUUM_PHASES, "physical_plan", "finish_deletions")
    if (any(calls[name] != 1 for name in required if name != "prune_total")
            or calls["prune_total"] > 1 or calls["prune_db_retained"] != calls["prune_total"]):
        raise BenchmarkError("missing or duplicate vacuum phase")
    elapsed = Counter()
    for event in phases:
        elapsed[event["phase"]] += event["seconds"]
    if (elapsed["prune_db_retained"] > elapsed["prune_total"]
            or elapsed["finish_deletions"] > elapsed["sweep_payloads"]):
        raise BenchmarkError("nested vacuum phase exceeds parent duration")
    serial = {key: elapsed[key] for key in VACUUM_PHASES}
    remainder = seconds - sum(serial.values())
    if remainder < -1e-9:
        raise BenchmarkError("vacuum phases exceed wall time")
    return dict(seconds=seconds, phases=serial, other_seconds=max(0, remainder),
                pruned=bool(calls["prune_total"]),
                prune_db_retained_seconds=elapsed["prune_db_retained"],
                finish_deletions_seconds=elapsed["finish_deletions"],
                compaction=compaction_summary(phases))


def window(trace, seconds, passes):
    """A pressure scan precedes each sequence of release/vacuum pairs."""
    events = trace["phases"]
    if not isinstance(events, list):
        raise BenchmarkError("missing vacuum phases")
    for event in events:
        if (not isinstance(event["phase"], str)
                or any(type(event[k]) not in (int, float) or not math.isfinite(event[k])
                       for k in ("seconds", "finished_seconds"))
                or not 0 <= event["seconds"] <= event["finished_seconds"] <= seconds):
            raise BenchmarkError("invalid vacuum timing interval")
    if not passes:
        if any(event["phase"].startswith("pressure_") for event in events):
            raise BenchmarkError("pressure work in cleanup window")
        return vacuum(events, seconds)
    if not events or events[0]["phase"] != "pressure_candidates":
        raise BenchmarkError("missing pressure scan")
    scan = events[0]["seconds"]
    batches = []
    phases = []
    release = None
    for event in events[1:]:
        name = event["phase"]
        if name == "pressure_release" and release is None:
            release = event["seconds"]
        elif name == "pressure_vacuum" and release is not None:
            batches.append(dict(release_seconds=release, **vacuum(phases, event["seconds"])))
            phases = []
            release = None
        elif release is None or name.startswith("pressure_"):
            raise BenchmarkError("unexpected pressure phase order")
        else:
            phases.append(event)
    if release is not None or len(batches) != passes:
        raise BenchmarkError("incomplete pressure vacuum sequence")
    if scan + sum(b["release_seconds"] + b["seconds"] for b in batches) > seconds + 1e-9:
        raise BenchmarkError("pressure phases exceed wall time")
    return dict(seconds=seconds, scan_seconds=scan, batches=batches)


def parse_profiles(output, metrics):
    profiles = {}
    expected = {(key.removesuffix("_vacuums"), stage)
                for key in metrics if key.endswith("_vacuums")
                for stage in ("pressure", "cleanup")}
    for line in output.splitlines():
        if not line.startswith("vacuum_profile "):
            continue
        try:
            _, label, stage, raw = line.split(" ", 3)
            if (label, stage) not in expected:
                raise BenchmarkError("unexpected or duplicate vacuum profile")
            expected.remove((label, stage))
            pressure = stage == "pressure"
            duration = metrics[label + ("_eviction_nanos" if pressure else "_cleanup_nanos")]
            passes = metrics[label + "_vacuums"] if pressure else 0
            trace = json.loads(raw)
            try:
                result = window(trace, duration / 1e9, passes)
            except BenchmarkError as error:
                raise BenchmarkError(f"{label} {stage} failed validation ({error})") from error
            if pressure:
                if any(batch["pruned"] for batch in result["batches"]) != ("_selected_" in label):
                    raise BenchmarkError("unexpected pruning under the retained hold")
            elif not result["pruned"]:
                raise BenchmarkError("missing logical prune after release")
            # Journal syncs occur inside several phases. Keep their total
            # alongside the wall-time breakdown so it is never added twice.
            sync = trace["ledger"]["journal_append_sync"]
            if (type(sync["count"]) is not int or sync["count"] < 1
                    or type(sync["seconds"]) not in (int, float)
                    or not 0 <= sync["seconds"] < math.inf):
                raise BenchmarkError("invalid pin journal sync timing")
            result["pin_ledger"] = trace["ledger"]
            profiles.setdefault(label, {})[stage] = result
        except (ValueError, KeyError, TypeError, OverflowError) as error:
            raise BenchmarkError("invalid vacuum profile") from error
    if expected:
        raise BenchmarkError("incomplete vacuum profile matrix")
    return profiles
