import json
import pathlib
import subprocess
import tempfile
import unittest
from unittest import mock

from benchmarks import dashboard, revisions
from benchmarks.suites import git_closure_links as suite


def samples(limit):
    return [dict(trees=trees, links_per_tree=width, link_limit=limit, nanos=100,
                 writer_rotations=int(trees == 9 and width >= limit))
            for width in (limit - 1, limit, limit + 1) for trees in (7, 8, 9)]


def stdout(rows):
    lines = [suite.SAMPLE + json.dumps(row) for row in rows]
    return f"test {suite.PROBE} ... " + "\n".join([*lines, "test result: ok. 1 passed; 0 failed;"])


class GitClosureLinkTests(unittest.TestCase):
    def test_requires_the_complete_matrix_and_exact_rotations(self):
        rows = samples(64)
        self.assertEqual(suite.parse_samples(stdout(rows), 64), rows)
        for invalid in (rows[:-1], rows + rows[:1], [*rows[:-1], dict(rows[-1], writer_rotations=0)],
                        [dict(rows[0], writer_rotations=False), *rows[1:]]):
            with self.assertRaises(suite.common.BenchmarkError):
                suite.parse_samples(stdout(invalid), 64)
        with self.assertRaises(suite.common.BenchmarkError):
            suite.parse_samples(stdout(rows).split("test result:")[0], 64)

    def test_revision_probe_keeps_every_workload_and_counter(self):
        name = "git-closure-import-links"
        revision = revisions.RevisionSpec("a", "a", "a", "a" * 40)
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(suite.common, "environment_metadata", return_value={}):
            binary = pathlib.Path(tmp) / "probe"
            binary.write_bytes(b"fixture")
            for profile, limit in [("smoke", 64), ("standard", 4096)]:
                output = pathlib.Path(tmp) / f"{profile}.json"
                rows = samples(limit)
                result = subprocess.CompletedProcess([], 0, stdout(rows), "")
                with mock.patch.object(suite.subprocess, "run", return_value=result) as probe:
                    self.assertEqual(revisions.invoke_suite(
                        name, revisions.SUITE_BUILD_SPECS[name], ["--profile", profile],
                        revision, binary, output), 0)
                self.assertEqual(probe.call_args.kwargs["env"]["CASITA_GIT_LINK_LIMIT"], str(limit))
                observations = dashboard.normalize_result(output)["observations"]
                self.assertEqual(len(observations), 9)
                self.assertEqual(
                    {(item["scale"]["trees"], item["scale"]["links_per_tree"],
                      item["scale"]["link_limit"], item["metrics"]["writer_rotations"]) for item in observations},
                    {(row["trees"], row["links_per_tree"], limit, row["writer_rotations"]) for row in rows})
