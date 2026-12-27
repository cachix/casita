import itertools
import json
import pathlib
import tempfile
import types
import unittest
from unittest import mock

from benchmarks import cli, dashboard
from benchmarks.suites import small_blob_pins as suite


class LayoutEvidence(unittest.TestCase):
    def test_default_matrix_covers_both_layouts_and_cutoff(self):
        self.run_fixture(wrong_layout=False)

    def test_old_probe_cannot_mislabel_packed_measurements_as_loose(self):
        self.run_fixture(wrong_layout=True)

    def test_probe_must_honor_upload_limit(self):
        self.run_fixture(wrong_layout=False, wrong_slots=True)

    def run_fixture(self, wrong_layout, wrong_slots=False):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            binary = root / "probe"
            binary.write_bytes(b"fixture")
            seen = []

            def run(command, *, env, **kwargs):
                layout = env["CASITA_BENCH_PIN_LAYOUT"]
                count = int(env["CASITA_BENCH_BLOBS"])
                size = int(env["CASITA_BENCH_BLOB_BYTES"])
                slots = int(env["CASITA_BENCH_UPLOAD_SLOTS"])
                seen.append((layout, size, slots))
                row = dict(layout="packed" if wrong_layout else layout,
                           count=count, bytes=size, nanos=1, ledger_edits=count,
                           upload_slots=32 if wrong_slots else slots,
                           correctness=suite.CORRECTNESS)
                return types.SimpleNamespace(returncode=0, stderr="", stdout=
                    "small_blob_pins_sample " + json.dumps(row) +
                    "\ntest result: ok. 1 passed; 0 failed;\n")

            with (mock.patch.object(suite.subprocess, "run", side_effect=run),
                  mock.patch.object(suite.common, "environment_metadata", return_value={})):
                arguments = ["--profile", "smoke", "--repetitions", "1", "--no-build",
                             "--probe-binary", str(binary), "--output", str(root / "out.json")]
                if wrong_layout or wrong_slots:
                    with self.assertRaises(suite.common.BenchmarkError):
                        suite.main(arguments)
                else:
                    self.assertEqual(suite.main(arguments), 0)
                    entry, = [e for e in cli.entrypoints() if e["id"] == "small-blob-pins"]
                    boundary = entry["boundaries"]
                    self.assertCountEqual(seen, itertools.product(
                        boundary["layouts"], boundary["bytes_per_file"], boundary["upload_concurrency"]))
                    observations = dashboard.normalize_result(root / "out.json")["observations"]
                    self.assertEqual(len(observations), len(seen))
                    self.assertTrue(all(o["metrics"]["ledger_edits"] == 16 for o in observations))
            result = json.loads((root / "out.json").read_text())
            self.assertEqual(result["complete"], not (wrong_layout or wrong_slots))
