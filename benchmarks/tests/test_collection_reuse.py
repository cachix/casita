import json
import pathlib
import tempfile
import unittest
from unittest import mock

from benchmarks import all as runner, cli, dashboard
from benchmarks.suites import collection_reuse as reuse


class CollectionReuseTests(unittest.TestCase):
    def setUp(self):
        self.fixture = {"root": "abc", "revision": "rev", "objects": 257,
                        "payloads": 257, "roots": 1}
        self.rows = [{"nanos": ns, "spill_files_opened": 0, "spill_peak_bytes": 0}
                     for ns in (400, 50, 30, 70)]
        self.batch = {"root": "abc", "revision": "rev", "memory_objects": 258,
                      "passes": self.rows}

    def test_all_builds_and_supplies_example_for_both_profiles(self):
        entry, = [item for item in cli.entrypoints() if item["id"] == "collection-reuse"]
        self.assertEqual(entry["target"], reuse.__name__)
        command, = runner.build_commands(["collection-reuse"], pathlib.Path("/build"))
        self.assertEqual(command[-2:], ["--example", "collection_reuse"])
        for profile in ("smoke", "standard"):
            args = runner.suite_arguments("collection-reuse", pathlib.Path("/bin"), profile, 2)
            self.assertEqual(args[args.index("--probe-binary") + 1], "/bin/collection_reuse")
            self.assertEqual(args[args.index("--repetitions") + 1], "2")
            self.assertTrue({255, 256, 257}.issubset(reuse.PROFILES[profile]))
            for links in reuse.PROFILES[profile]:
                self.assertEqual(reuse.memory_limits(links + 2),
                                 [32, links + 1, links + 2, links + 3, 250000])
        self.assertEqual(reuse.memory_limits(32), [31, 32, 33, 250000])

    def test_first_call_excluded_from_reuse_median_and_order_preserved(self):
        first, reused = reuse.batch_samples(self.batch, self.fixture, 258, 3)
        self.assertEqual(first["operation"], "collect-first")
        self.assertEqual(first["wall_seconds"], 400e-9)
        self.assertEqual(reused["operation"], "collect-reused")
        self.assertEqual(reused["wall_seconds"], 50e-9)
        self.assertEqual(reused["passes"], self.rows[1:])

    def test_invalid_identity_limits_or_partial_batch_rejected(self):
        for change in ({"root": "def"}, {"revision": "new"}, {"memory_objects": 256},
                       {"passes": self.rows[:-1]}, {"passes": self.rows * 2}):
            with self.subTest(change=change), self.assertRaises(reuse.common.BenchmarkError):
                reuse.batch_samples({**self.batch, **change}, self.fixture, 258, 3)

    def test_validate_every_pass_including_at_spill_limit(self):
        for change in ({"nanos": 0}, {"nanos": True}, {"spill_files_opened": -1},
                       {"spill_peak_bytes": 1}):
            self.rows[-1] = {**self.rows[0], **change}
            with self.subTest(change=change), self.assertRaises(reuse.common.BenchmarkError):
                reuse.batch_samples(self.batch, self.fixture, 258, 3)
        self.batch["memory_objects"] = 257
        for row in self.rows[1:]:
            row.update(spill_files_opened=1, spill_peak_bytes=1024)
        with self.assertRaises(reuse.common.BenchmarkError):
            reuse.batch_samples(self.batch, self.fixture, 257, 3)
        self.rows[0].update(spill_files_opened=1, spill_peak_bytes=1024)
        with self.assertRaises(reuse.common.BenchmarkError):
            reuse.batch_samples(self.batch, self.fixture, 257, 3)
        first, reused = reuse.batch_samples(self.batch, self.fixture, 257, 3,
                                            artifact={"spills_at_limit": True})
        self.assertEqual(first["cache_policy"], "spill")
        self.assertEqual(reused["spill_peak_bytes"], 1024)

    def test_profile_covers_exact_fit_and_overflow_and_keeps_distinct_operations(self):
        entry, = [item for item in cli.entrypoints() if item["id"] == "spill-phases"]
        self.assertEqual(entry["default_arguments"], ["--profile-spill"])
        args = runner.suite_arguments("spill-phases", pathlib.Path("/bin"), "smoke", 1)
        self.assertIn("/bin/collection_reuse", args)
        for limit in (256, 257, 258):
            self.batch["memory_objects"] = limit
            spill = limit < 257
            for row in self.rows:
                row.update(spill_files_opened=int(spill), spill_peak_bytes=256 if spill else 0,
                           spill_ns=dict(open=4 if spill else 0, write=3 if spill else 0,
                                         read=2 if spill else 0))
            samples = reuse.batch_samples(self.batch, self.fixture, limit, 3, profile_spill=True)
            for sample in samples:
                sample.update(status="ok", objects=257)
            with tempfile.TemporaryDirectory() as directory:
                path = pathlib.Path(directory) / "probe.json"
                path.write_text(json.dumps({"schema_version": 1, "suite_id": "graph-traversal",
                                            "samples": samples}))
                result = dashboard.normalize_result(path)
            first, reused = result["observations"]
            self.assertEqual(first["operation"], "collect-first-profiled")
            self.assertEqual(reused["operation"], "collect-reused-profiled")
            self.assertEqual(reused["metrics"]["spill_read_seconds"], 2e-9 if spill else 0)
            with self.assertRaises(reuse.common.BenchmarkError):
                reuse.batch_samples(self.batch, self.fixture, limit, 3)

    def test_reject_partial_or_invalid_spill_phase_totals(self):
        self.batch["memory_objects"] = 256
        for row in self.rows:
            row.update(spill_files_opened=1, spill_peak_bytes=1024,
                       spill_ns=dict(open=1, read=2, write=3))
        for read in (False, None, 0, -1, 70):
            self.rows[-1]["spill_ns"]["read"] = read
            with self.subTest(read=read), self.assertRaisesRegex(reuse.common.BenchmarkError, "timings"):
                reuse.batch_samples(self.batch, self.fixture, 256, 3, profile_spill=True)
        del self.rows[-1]["spill_ns"]["read"]
        with self.assertRaisesRegex(reuse.common.BenchmarkError, "timings"):
            reuse.batch_samples(self.batch, self.fixture, 256, 3, profile_spill=True)

    def test_bad_inventory_or_leftover_files_abort_audit(self):
        with tempfile.TemporaryDirectory() as directory:
            work = pathlib.Path(directory)
            with mock.patch.object(reuse, "probe", return_value={**self.fixture, "payloads": 256}):
                with self.assertRaisesRegex(reuse.common.BenchmarkError, "graph"):
                    reuse.audit("probe", work, "seed", {}, 257)
            spill = work / "repository" / "spill"
            spill.mkdir(parents=True)
            (spill / "leaked").touch()
            with mock.patch.object(reuse.fsck, "checked", return_value="{}"):
                with self.assertRaisesRegex(reuse.common.BenchmarkError, "spill"):
                    reuse.probe("probe", work, "collect", 32, 3)

    def test_pairs_alternate_order_and_require_final_audit(self):
        args = mock.Mock(artifacts=[{"path": v, "variant": v, "sha256": v}
                                    for v in ("baseline", "candidate")],
                         repetitions=2, iterations=3, memory_objects=[258], profile_spill=False)
        with tempfile.TemporaryDirectory() as directory, \
                mock.patch.object(reuse, "audit", side_effect=[self.fixture, {**self.fixture, "root": "changed"}]), \
                mock.patch.object(reuse, "probe", return_value=self.batch) as probe:
            with self.assertRaisesRegex(reuse.common.BenchmarkError, "changed"):
                reuse.run_fixture(args, pathlib.Path(directory), 255)
        self.assertEqual([call.args[0] for call in probe.call_args_list],
                         ["baseline", "candidate", "candidate", "baseline"])
