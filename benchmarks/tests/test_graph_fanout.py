import json
import pathlib
import subprocess
import tempfile
import unittest
from unittest import mock

from benchmarks import all as runner, cli, dashboard
from benchmarks.suites import graph_fanout as fanout


class GraphFanoutTests(unittest.TestCase):
    def test_all_builds_cli_and_covers_both_sides_of_page_boundary(self):
        entry, = [item for item in cli.entrypoints() if item["id"] == "graph-fanout"]
        self.assertEqual(entry["target"], fanout.__name__)
        command, = runner.build_commands(["graph-fanout"], pathlib.Path("/build"))
        self.assertIn("casita", command)
        for profile in ("smoke", "standard"):
            args = runner.suite_arguments("graph-fanout", pathlib.Path("/bin"), profile, 1)
            self.assertIn("/bin/casita", args)
            self.assertTrue({255, 256, 257}.issubset(fanout.PROFILES[profile]))

    def test_inspection_requires_root_and_complete_exact_closure(self):
        output = "key abc\nlinks 1\n  child\nclosure Complete { objects: 257 }\n"
        fanout.check_closure(output, "abc", 257)
        for bad in (output.replace("abc", "def"), output.replace("257", "256"),
                    output.replace("links 1", "links 2"), "closure Missing", ""):
            with self.assertRaises(fanout.common.BenchmarkError):
                fanout.check_closure(bad, "abc", 257)

    def test_spill_control_requires_specific_failure_and_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            failure = subprocess.CompletedProcess([], 1, "", "spilled traversal state reached 100 bytes")
            with mock.patch.object(fanout.subprocess, "run", return_value=failure):
                fanout.check_spill_path([], root, "abc", 257, True)
                with self.assertRaises(fanout.common.BenchmarkError):
                    fanout.check_spill_path([], root, "abc", 257, False)
                failure.stderr = "other failure"
                with self.assertRaises(fanout.common.BenchmarkError):
                    fanout.check_spill_path([], root, "abc", 257, True)
                failure.stderr = "spilled traversal state reached 100 bytes"
                (root / "spill").mkdir()
                (root / "spill" / "abandoned").touch()
                with self.assertRaisesRegex(fanout.common.BenchmarkError, "temporary files"):
                    fanout.check_spill_path([], root, "abc", 257, True)

    def test_gc_requires_zero_removals_and_expected_spill(self):
        with tempfile.TemporaryDirectory() as directory:
            stdout = pathlib.Path(directory) / "gc"
            output = ("revision unchanged; removed 0 object record(s), 0 payload(s), 0 chunk(s)\n"
                      "traversal-spill-files-opened 2; traversal-spill-peak-bytes 1234\n")
            stdout.write_text(output)
            self.assertEqual(fanout.check_collection(stdout, "spill")["spill_files_opened"], 2)
            with self.assertRaises(RuntimeError):
                fanout.check_collection(stdout, "memory")
            stdout.write_text(output.replace("0 payload", "1 payload"))
            with self.assertRaises(fanout.common.BenchmarkError):
                fanout.check_collection(stdout, "spill")

    def test_dashboard_keeps_paired_variants_separate(self):
        samples = [{"operation": "object-show", "variant": variant, "wall_seconds": seconds,
                    "objects": 257, "status": "ok"}
                   for variant, seconds in (("baseline", 0.1), ("candidate", 0.2))]
        result = {"samples": samples, "suite_id": "graph-traversal", "schema_version": 1}
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "fanout.json"
            path.write_text(json.dumps(result))
            run = dashboard.normalize_result(path)
        self.assertEqual({row["implementation"]: row["metrics"]["wall_seconds"]
                          for row in run["observations"]},
                         {"casita-baseline": 0.1, "casita-candidate": 0.2})
