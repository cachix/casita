import json
import pathlib
import unittest

from benchmarks import all as runner, cli
from benchmarks.suites import pin_window as suite


class PinWindowTests(unittest.TestCase):
    def test_all_profiles_cover_the_window_and_fast_path_boundaries(self):
        name = "s3-pin-window"
        entry, = [e for e in cli.entrypoints() if e["id"] == name]
        boundaries = entry["boundaries"]
        binary_dir = pathlib.Path("/bin")
        command, = runner.build_commands([name], binary_dir)
        self.assertIn("--lib", command)
        for profile, files in zip(("smoke", "standard"), boundaries["files"], strict=True):
            flags = runner.suite_arguments(name, binary_dir, profile, 1)
            args = suite.build_parser().parse_args([*flags, "--output", "results.json"])
            self.assertEqual(args.probe_binary, binary_dir / "casita-lib-test")
            self.assertEqual(args.files, files)
            self.assertEqual(args.file_kib, boundaries["file_kib"])
            self.assertEqual(args.file_concurrency, boundaries["file_concurrency"])
            self.assertEqual(args.repetitions, 1)
        self.assertEqual(list(suite.WINDOWS), boundaries["window_ms"])
        orders = [suite.order(i) for i in range(1, 4)]
        for position in zip(*orders):
            self.assertCountEqual(position, [0, 1, 4])

    def test_probe_rejects_mismatched_imports_and_inconsistent_counts(self):
        counts = dict(window_ms=0, file_concurrency=16, chunks=128, chunk_batches=8,
                      pin_gets=1, pin_puts=16, waits=0, root="root", import_nanos=100)
        def output(**changes):
            return "pin_window " + json.dumps(counts | changes) + "\ntest result: ok. 1 passed;\n"

        expected = ("root", 128)
        self.assertEqual(suite.parse_sample(output(), 16, 0, None), counts)
        suite.parse_sample(output(window_ms=4, waits=8), 16, 4, expected)
        for changes in (dict(window_ms=1), dict(file_concurrency=1), dict(root="other"),
                        dict(chunks=127), dict(chunks=None), dict(chunk_batches=129),
                        dict(pin_puts=8), dict(pin_gets=2), dict(waits=1), dict(import_nanos=0)):
            with self.subTest(changes=changes), self.assertRaises(suite.bench.BenchmarkError):
                suite.parse_sample(output(**changes), 16, 0, expected)
        for text in ("", output() * 2, output().replace("ok.", "FAILED.")):
            with self.assertRaises(suite.bench.BenchmarkError):
                suite.parse_sample(text, 16, 0, expected)
