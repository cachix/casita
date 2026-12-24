import datetime as dt
import json
import pathlib
import tempfile
import unittest

from benchmarks import all as runner, cli, dashboard
from benchmarks.suites import collection_phases as phases
from benchmarks.suites.repository import BenchmarkError


END = dt.datetime(2026, 12, 16, tzinfo=dt.UTC)


def marker(span, message, remaining_ms):
    stamp = END - dt.timedelta(milliseconds=remaining_ms)
    return {"target": "casita::cli", "timestamp": stamp.isoformat(),
            "span": {"name": span}, "fields": {"message": message}}


def timer(name, seconds):
    return {"target": "casita::collection_timing",
            "fields": {"phase": name, "elapsed_seconds": seconds}}


def events():
    return [
        marker("repository.open", "new", 36), marker("repository.open", "close", 30),
        marker("repository.collection", "new", 29),
        timer("collector_admission", .003), timer("logical_mark", .004),
        timer("logical_plan", .007), timer("physical_mark", .005),
        timer("physical_plan", .012), timer("finish_deletions", .001),
        timer("sweep_payloads", .002), marker("repository.collection", "close", 9),
        marker("cli.run", "close", 7), marker(None, "CLI command completed", 6),
    ]


def parse(rows):
    return phases.parse_trace("\n".join(map(json.dumps, rows)), .040, END)


class CollectionPhasesTests(unittest.TestCase):
    def test_registered_mode_and_cli_for_both_profiles(self):
        entry, = [item for item in cli.entrypoints() if item["id"] == "collection-phases"]
        self.assertEqual(entry["target"], "benchmarks.suites.graph_fanout")
        self.assertEqual(entry["default_arguments"], ["--collection-phases"])
        build, = runner.build_commands(["collection-phases"], pathlib.Path("/build"))
        self.assertIn("casita", build)
        for profile in ("smoke", "standard"):
            args = runner.suite_arguments("collection-phases", pathlib.Path("/bin"), profile, 3)
            self.assertIn("/bin/casita", args)
            self.assertIn("3", args)

    def test_disjoint_intervals_cover_wall_time_without_nested_timers(self):
        measured = parse(events())
        self.assertAlmostEqual(sum(measured.values()), .040)
        self.assertAlmostEqual(measured["startup"], .004)
        self.assertAlmostEqual(measured["open"], .006)
        self.assertAlmostEqual(measured["logical_mark"], .004)
        self.assertAlmostEqual(measured["physical_mark"], .005)
        self.assertAlmostEqual(measured["sweep_payloads"], .002)
        self.assertAlmostEqual(measured["collection_other"], .006)
        self.assertAlmostEqual(measured["teardown"], .003)
        self.assertAlmostEqual(measured["exit"], .006)

    def test_rejects_missing_duplicate_unordered_and_impossible_intervals(self):
        rows = events()
        for bad in (rows[:-1], rows[:3] + rows[4:], [rows[0], *rows],
                    [*rows[:4], *rows[3:]], [*rows[:3], rows[4], rows[3], *rows[5:]],
                    [rows[3], *rows[:3], *rows[4:]],
                    [marker("repository.open", "new", 41), *rows[1:]],
                    [*rows[:-1], marker(None, "CLI command completed", 8)]):
            with self.assertRaises(BenchmarkError):
                parse(bad)
        for invalid in (-1, float("nan"), float("inf"), True, .050):
            with self.assertRaises(BenchmarkError):
                parse([*rows[:3], timer("collector_admission", invalid), *rows[4:]])
        with self.assertRaises(BenchmarkError):
            phases.parse_trace("not JSON", .04, END)

    def test_dashboard_keeps_control_out_of_phase_medians(self):
        traced = {"operation": "collect-traced", "status": "ok",
                  "wall_seconds": .04, "phase_seconds": parse(events())}
        control = {"operation": "collect", "status": "ok", "wall_seconds": .03}
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "collection-phases.json"
            path.write_text(json.dumps({"schema_version": 1, "suite_id": "graph-traversal",
                                        "samples": [traced, control]}))
            run = dashboard.normalize_result(path)
        metrics = {row["operation"]: row["metrics"] for row in run["observations"]}
        self.assertNotIn("open_seconds", metrics["collect"])
        self.assertAlmostEqual(metrics["collect-traced"]["open_seconds"], .006)
