import json
import pathlib
import tempfile
import unittest
from dataclasses import asdict
from unittest import mock

from benchmarks import all as all_suites, cli, dashboard, revisions
from benchmarks.suites import collection_inventory as inventory


class CollectionInventoryTests(unittest.TestCase):
    def case(self, fixture, limit):
        return dict(**asdict(fixture), file_chunks=fixture.file_chunks, memory_limit=limit, seconds=0.01,
                    spill_files=0 if limit >= fixture.in_memory else 2,
                    spill_peak_bytes=0 if limit >= fixture.in_memory else 8192,
                    logical_removed=5, payloads_removed=5,
                    chunks_removed=5, correctness=inventory.CORRECTNESS)

    def output(self, case):
        return (f"test {inventory.PROBE} ... collection_inventory_sample {json.dumps(case)}\n"
                "test result: ok. 1 passed; 0 failed; 0 ignored;\n")

    def test_parser_rejects_failed_missing_duplicate_or_corrupted_results(self):
        fixture = inventory.Fixture("repeated", 257)
        case = self.case(fixture, 17)
        self.assertEqual(inventory.parse_sample(self.output(case), fixture, 17), case)
        for key, value in [("shape", "shared"), ("manifest_chunks", 3), ("file_chunks", 256),
                           ("count", True), ("memory_limit", 18), ("correctness", "unchecked"),
                           ("seconds", float("nan")), ("seconds", float("inf")), ("seconds", -1),
                           ("seconds", True), ("spill_files", 0), ("spill_peak_bytes", -1),
                           ("chunks_removed", 0), ("logical_removed", 4), ("payloads_removed", 6)]:
            with self.subTest(key=key, value=value), self.assertRaises(inventory.common.BenchmarkError):
                inventory.parse_sample(self.output({**case, key: value}), fixture, 17)
        for output in ("", self.output(case) * 2, self.output(case).replace("1 passed", "0 passed"),
                       "collection_inventory_sample {invalid\ntest result: ok. 1 passed; 0 failed;"):
            with self.assertRaises(inventory.common.BenchmarkError):
                inventory.parse_sample(output, fixture, 17)

    def test_standard_matrix_covers_real_inventory_sizes(self):
        fixtures = list(inventory.fixtures("standard", inventory.SHAPES, None, None))
        for shape in ("repeated", "distinct", "shared"):
            counts = {f.count for f in fixtures if f.shape == shape}
            for extra in (1, 5, 6):
                self.assertLessEqual({255, 256, 257}, {n + extra for n in counts})
            self.assertIn(8192, counts)
        large = [f for f in fixtures if f.shape == "large"]
        self.assertEqual({f.manifest_chunks for f in large}, {255, 256, 257, 4096})
        for fixture in large:
            self.assertEqual(fixture.file_chunks, fixture.manifest_chunks + 1)
            self.assertEqual(fixture.boundary, fixture.manifest_chunks + 2)

    def measure(self, command, stdout, stderr, *, exit_code=0, **kwargs):
        self.assertEqual(command.steps[0][1:], [inventory.PROBE, "--exact", "--ignored", "--nocapture"])
        fixture = inventory.Fixture(
            command.env["CASITA_COLLECTION_INVENTORY_SHAPE"],
            int(command.env["CASITA_COLLECTION_INVENTORY_COUNT"]),
            int(command.env["CASITA_COLLECTION_INVENTORY_CHUNKS"]),
        )
        case = self.case(fixture, int(command.env["CASITA_COLLECTION_INVENTORY_MEMORY"]))
        stdout.write_text(self.output(case))
        stderr.write_text("fixture failure" if exit_code else "")
        return dict(exit_code=exit_code, wall_seconds=99, max_rss_bytes=1234)

    def run_fixture(self, root, *, exit_code=0, options=()):
        binary = root / "probe"
        binary.write_bytes(b"test-only probe")
        output = root / "result.json"

        def measured(*args, **kwargs):
            return self.measure(*args, exit_code=exit_code, **kwargs)

        with mock.patch.object(inventory.common, "measured_command", side_effect=measured), \
                mock.patch.object(inventory.common, "environment_metadata", return_value={}):
            args = ["--profile", "smoke", "--repetitions", "1", "--probe-binary", str(binary),
                    "--no-build", "--output", str(output), *options]
            if exit_code:
                with self.assertRaisesRegex(inventory.common.BenchmarkError, "probe failed"):
                    inventory.main(args)
            else:
                self.assertEqual(inventory.main(args), 0)
        return json.loads(output.read_text())

    def test_smoke_crosses_frontier_and_live_set_boundaries_and_preserves_raw_output(self):
        with tempfile.TemporaryDirectory() as temporary:
            result = self.run_fixture(pathlib.Path(temporary))
        self.assertTrue(result["complete"])
        samples = result["samples"]
        self.assertEqual({s["shape"] for s in samples}, set(inventory.SHAPES))
        self.assertEqual({(s["entries"], s["spill_memory_objects"]) for s in samples if s["shape"] == "repeated"},
                         {(n, limit) for n in (254, 255, 256, 257)
                          for limit in (17, n, n + 1, n + 2, n * 17 + 128)})
        self.assertEqual(len(samples), 35)
        self.assertEqual(len(result["processes"]), len(samples))
        self.assertTrue(all(p["stdout"] and p["exit_code"] == 0 for p in result["processes"]))
        self.assertTrue(all(s["wall_seconds"] == 0.01 for s in result["samples"]))

    def test_failure_is_incomplete_and_retains_raw_process_result(self):
        with tempfile.TemporaryDirectory() as temporary:
            result = self.run_fixture(pathlib.Path(temporary), exit_code=7)
        self.assertFalse(result["complete"])
        self.assertEqual(result["samples"], [])
        self.assertEqual(result["processes"][0]["exit_code"], 7)
        self.assertEqual(result["processes"][0]["stderr"], "fixture failure")

    def test_dashboard_preserves_boundaries_and_rejects_incomplete_results(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = pathlib.Path(temporary)
            result = self.run_fixture(root, options=("--counts", "257", "--manifest-chunks", "255,256,257",
                                                     "--memory-limits", "17"))
            output = root / "result.json"
            observations = dashboard.normalize_result(output)["observations"]
            self.assertEqual(len(observations), 6)
            self.assertEqual(len({o["workload"] for o in observations}), 6)
            fields = ("shape", "entries", "manifest_chunks", "spill_memory_objects")
            self.assertEqual({tuple(o["scale"][k] for k in fields) for o in observations},
                             {tuple(s[k] for k in fields) for s in result["samples"]})
            self.assertTrue(all(o["cache_policy"] == "first" for o in observations))
            self.assertTrue(all(o["metrics"]["wall_seconds"] == 0.01 for o in observations))
            result["complete"] = False
            output.write_text(json.dumps(result))
            with self.assertRaisesRegex(ValueError, "incomplete"):
                dashboard.normalize_result(output)

    def test_matrix_validation_rejects_missing_and_altered_cases(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            result = self.run_fixture(root, options=("--shape", "large", "--memory-limits", "17,64"))
            inventory.validate_matrix(result)
            result["samples"][0]["wall_seconds"] *= 2
            with self.assertRaisesRegex(ValueError, "disagrees"):
                inventory.validate_matrix(result)
            for field in ("samples", "processes", "schedule"):
                result[field].pop(0)
            with self.assertRaisesRegex(ValueError, "incomplete"):
                inventory.validate_matrix(result)

    def test_report_pairs_by_round_and_rejects_different_matrices(self):
        def run(seconds):
            return {"observations": [{
                "scale": dict(shape="shared", entries=257, manifest_chunks=2, spill_memory_objects=17),
                "status": "ok", "samples": 1,
                "metrics": dict(wall_seconds=seconds, spill_files=2, spill_peak_bytes=8192, max_rss_bytes=1234),
            }]}

        series = [("base", [run(1), run(4)]), ("membership", [run(2), run(2)]),
                  ("candidate", [run(1), run(1)])]
        series[0][1][0]["observations"][0]["metrics"]["spill_files"] = 3
        with self.assertRaisesRegex(inventory.common.BenchmarkError, "rounds"):
            inventory.paired_report(series, "base", 3)
        report = inventory.paired_report(series, "base", 2)
        self.assertIn("| base | 2500.000 | 2.5 | 8192 | 1234 |", report)
        self.assertIn("| membership | 2000.000 | 2 | 8192 | 1234 |", report)
        self.assertIn("| base | 1.250 | 0.500–2.000 | 1/2 |", report)
        self.assertIn("| base | 0.625 | 0.250–1.000 | 1/2 |", report)
        self.assertIn("| membership | 0.500 | 0.500–0.500 | 2/2 |", report)
        series[-1][1][-1]["observations"][0]["scale"]["shape"] = "distinct"
        with self.assertRaisesRegex(inventory.common.BenchmarkError, "matrix changed"):
            inventory.paired_report(series, "base", 2)

    def test_locked_revision_comparison_and_provenance_failures(self):
        for fault in (None, "lockfile", "identical", "changed"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as directory:
                root = pathlib.Path(directory)
                source = root / "source"
                repository = source / "crates/casita/src/repository"
                repository.mkdir(parents=True)
                (repository / "mod.rs").write_text("mod collection;\n")
                (source / "Cargo.lock").write_text("fixture lock")
                targets = []
                binaries = []
                selected = [revisions.RevisionSpec(label, label, label, digit * 40)
                            for label, digit in (("base", "a"), ("membership", "b"), ("candidate", "c"))]

                def build(worktree, target, destination, spec):
                    self.assertIn("--locked", revisions.cargo_build_command(worktree, spec))
                    self.assertTrue((repository / "collection_inventory_tests.rs").is_file())
                    if fault == "lockfile":
                        (source / "Cargo.lock").write_text(target.name)
                    targets.append(target)
                    destination.parent.mkdir(parents=True)
                    destination.write_text("same" if fault == "identical" else target.name)
                    binaries.append(destination)
                    return destination

                def measure(*args, **kwargs):
                    if fault == "changed":
                        binaries[0].write_text("changed")
                    return self.measure(*args, **kwargs)

                output = root / "output"
                with (
                    mock.patch.object(revisions, "resolve_revisions", return_value=selected),
                    mock.patch.object(revisions, "git_output", return_value="e" * 40),
                    mock.patch.object(revisions, "create_worktree", return_value=source),
                    mock.patch.object(revisions, "checkout_worktree"),
                    mock.patch.object(revisions, "remove_worktree"),
                    mock.patch.object(revisions, "build_artifact", side_effect=build),
                    mock.patch.object(revisions.subprocess, "check_output", return_value="rustc version"),
                    mock.patch.object(inventory.common, "measured_command", side_effect=measure),
                    mock.patch.object(inventory.common, "environment_metadata", return_value={}),
                ):
                    code = revisions.main([
                        "base", "membership", "candidate", "--suite", "collection-inventory",
                        "--output-dir", str(output), "--repetitions", "1", "--",
                        "--shape", "shared", "--counts", "257", "--memory-limits", "17",
                    ])
                execution = json.loads((output / "execution.json").read_text())
                self.assertFalse((repository / "collection_inventory_tests.rs").exists())
                self.assertEqual(len(set(targets)), 3)
                if fault:
                    self.assertEqual(code, 2)
                    self.assertEqual(execution["status"], "failed")
                    self.assertIn(fault, execution["error"])
                    self.assertFalse((output / "series.md").exists())
                else:
                    self.assertEqual(code, 0)
                    self.assertEqual(execution["status"], "completed")
                    self.assertIn("| membership | 1.000 |", (output / "series.md").read_text())
                    self.assertIn("effective_crate_sha256", execution["builds"]["base"])

    def test_permanent_registration(self):
        manifest = json.loads((cli.ROOT / "benchmarks/manifest.json").read_text())
        entry = next(e for e in manifest["entrypoints"] if e["id"] == "collection-inventory")
        self.assertEqual(entry["target"], "benchmarks.suites.collection_inventory")
        self.assertEqual(all_suites.SMOKE["collection-inventory"], ["--profile", "smoke"])
        build = revisions.SUITE_BUILD_SPECS["collection-inventory"]
        self.assertEqual(build.cargo_arguments, (*inventory.CARGO_ARGUMENTS, "--locked"))


if __name__ == "__main__":
    unittest.main()
