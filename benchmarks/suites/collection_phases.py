"""Decode the CLI's JSON tracing for the no-removals collection workload."""
from __future__ import annotations

import datetime as dt
import json
import math

from benchmarks.suites.repository import BenchmarkError


FILTER = ("casita::cli=info,casita::repository::open=info,"
          "casita::repository::collection=info,casita::collection_timing=debug")

# These monotonic intervals are disjoint. The plan totals and finish_deletions
# nest other intervals and must not be added to them.
TIMERS = ("collector_admission", "logical_mark", "physical_mark", "sweep_payloads")
OPEN = "repository.open"
GC = "repository.collection"
MILESTONES = ((OPEN, "new"), (OPEN, "close"), (GC, "new"), (GC, "close"),
              ("cli.run", "close"), (None, "CLI command completed"))


def parse_trace(stderr, wall_seconds, finished_at):
    """Split elapsed time into disjoint intervals, including process overhead."""
    times = {}
    phases = {}
    try:
        for line in stderr.splitlines():
            event = json.loads(line)
            fields = event["fields"]
            marker = (event.get("span", {}).get("name"), fields.get("message"))
            if marker in MILESTONES:
                if marker in times:
                    raise BenchmarkError(f"duplicate collection trace marker {marker}")
                times[marker] = dt.datetime.fromisoformat(event["timestamp"])
            phase = fields.get("phase")
            if event["target"] == "casita::collection_timing" and phase in TIMERS:
                if (GC, "new") not in times or (GC, "close") in times:
                    raise BenchmarkError(f"phase outside collection span: {phase}")
                duration = fields["elapsed_seconds"]
                if (phase in phases or type(duration) not in (int, float)
                        or not math.isfinite(duration) or duration < 0):
                    raise BenchmarkError(f"duplicate or invalid collection phase {phase}")
                phases[phase] = duration
        if tuple(times) != MILESTONES or tuple(phases) != TIMERS:
            raise BenchmarkError("missing or out-of-order collection trace events")
        start, opened, collecting, collected, closed, completed = times.values()
        if not start <= opened <= collecting <= collected <= closed <= completed <= finished_at:
            raise BenchmarkError("inconsistent collection trace timestamps")
    except (AttributeError, KeyError, TypeError, ValueError) as error:
        raise BenchmarkError(f"invalid JSON collection trace: {error}") from error

    # Spans are UTC timestamps. The outer wall timer and the Rust phase
    # durations are monotonic. Reject clock jumps that break the accounting.
    other = (collected - collecting).total_seconds() - sum(phases.values())
    startup = wall_seconds - (finished_at - start).total_seconds()
    if not math.isfinite(wall_seconds) or other < 0 or startup < 0:
        raise BenchmarkError("collection trace exceeds enclosing interval")
    return {
        "startup": startup,
        "open": (opened - start).total_seconds(),
        "dispatch": (collecting - opened).total_seconds(),
        **phases,
        "collection_other": other,
        "teardown": (completed - collected).total_seconds(),
        "exit": (finished_at - completed).total_seconds(),
    }
