import json
import pathlib
import tempfile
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
            self.assertTrue(args.batch_boundaries)
            self.assertEqual(list(suite.BATCH_FILES), boundaries["batch_files"])
            edge = [case for case in suite.cases(args) if case[0] == 8]
            self.assertEqual(sorted(c[1] for c in edge), sorted(set([files, *suite.BATCH_FILES])))
            self.assertTrue(all(16 in c[2] and set(suite.COMPARISONS["uniform"]) <= set(c[3]) for c in edge))
            slow = [case for case in suite.cases(args) if case[0] in suite.SLOW_READS]
            self.assertEqual(list(suite.SLOW_READS.values()), boundaries["slow_reader_ms"])
            self.assertEqual(suite.BOUND_MS, boundaries["queue_bound_ms"])
            self.assertTrue(all("bounded" in c[3] for c in edge))
            self.assertCountEqual(slow, [(shape, n, [16], ("0ms", "uniform", "bounded"))
                                         for shape in suite.SLOW_READS for n in {files, 15, 16, 17}])
            self.assertEqual(list(suite.OUTLIERS.values()), boundaries["outliers_kib"])
            self.assertEqual(args.file_kib, [*boundaries["file_kib"], "mixed", *suite.OUTLIERS])
            self.assertEqual(list(suite.COMPARISONS[args.compare]), boundaries["variants"])
            self.assertEqual(list(suite.MIXED_KIB), boundaries["mixed_kib"])
            self.assertEqual(args.file_concurrency, boundaries["file_concurrency"])
            self.assertEqual(args.repetitions, 1)
        self.assertEqual(list(suite.WINDOWS), boundaries["window_ms"])
        self.assertEqual(suite.COMPARISONS["uniform"], ("0ms", "batch", "uniform"))
        self.assertEqual(suite.COMPARISONS["batch"], ("0ms", "batch"))
        self.assertEqual(suite.COMPARISONS["packs"], ("0ms", "reuse"))
        self.assertEqual(suite.COMPARISONS["opening"], ("0ms", "grouped", "opening"))
        for variants in suite.COMPARISONS.values():
            orders = [suite.order(i, variants) for i in range(1, 1 + len(variants))]
            for position in zip(*orders):
                self.assertCountEqual(position, variants)

    def test_mixed_fixture_includes_partial_cycles(self):
        with tempfile.TemporaryDirectory() as work:
            source = pathlib.Path(work) / "mixed"
            self.assertEqual(suite.fixture(source, 7, "mixed"), 4)
            self.assertEqual([p.stat().st_size // 1024 for p in sorted(source.iterdir())],
                             [8, 127, 128, 129, 1024, 8, 127])

    def test_uniform_selection_skips_only_the_group_with_an_outlier(self):
        with tempfile.TemporaryDirectory() as work:
            source = pathlib.Path(work) / "outlier"
            self.assertEqual(suite.fixture(source, 16, "outlier-128"), 15)
            self.assertEqual([p.stat().st_size // 1024 for p in sorted(source.iterdir())],
                             [8] * 8 + [128] + [8] * 7)
        if suite.os.name == "posix":
            self.assertEqual(suite.uniform_counts("outlier-127", 128, 16), (128, 120))
            for kib in ("outlier-128", "outlier-129", "outlier-1024"):
                self.assertEqual(suite.uniform_counts(kib, 128, 16), (112, 105))
            self.assertEqual(suite.uniform_counts("mixed", 128, 16), (0, 0))
            self.assertEqual(suite.uniform_counts(8, 128, 1), (0, 0))
            self.assertEqual(suite.uniform_counts(8, 15, 16), (0, 0))
            self.assertEqual(suite.uniform_counts(8, 17, 16), (16, 15))
            self.assertEqual(suite.uniform_counts(8, 1025, 15), (1024, 955))

    def test_slow_reader_controls_share_bytes_and_cover_partial_groups(self):
        args = suite.build_parser().parse_args(["--file-kib", "slow", "--files", "16",
                                                 "--file-concurrency", "16", "--batch-boundaries",
                                                 "--output", "results.json"])
        self.assertEqual(len(list(suite.cases(args))), 18)
        with tempfile.TemporaryDirectory() as work:
            for shape in [8, *suite.SLOW_READS]:
                source = pathlib.Path(work) / str(shape)
                self.assertEqual(suite.fixture(source, 16, shape), 16)
                self.assertEqual(suite.uniform_counts(shape, 16, 16), suite.uniform_counts(8, 16, 16))
                for path in source.iterdir():
                    self.assertEqual(path.read_bytes(), (source.parent / "8" / path.name).read_bytes())

    def test_slow_reader_checks_counts_and_paired_times(self):
        slow = dict(delay_ms=10, pause_nanos=10_000_000, staged=4, peers_before_resume=2,
                    staged_before_resume=3, peer_wait_nanos=[0, 0], peer_stage_nanos=[8, 12])
        sample = dict(import_nanos=20_000_000, uniform=False, small_readers=0, queue_waits=0,
                      queue_timeouts=0, queue_bypasses=0)
        suite.check_slow(sample, None, 4, 3)
        data = dict(sample, slow=slow.copy())
        suite.check_slow(data, 10, 4, 3)
        self.assertEqual(data["slow"]["median_peer_stage_nanos"], 10)
        for change in (dict(staged=3), dict(delay_ms=0), dict(pause_nanos=0),
                       dict(peer_stage_nanos=[1]), dict(peer_wait_nanos=[1, 0]),
                       dict(peers_before_resume=3), dict(staged_before_resume=1)):
            with self.subTest(change=change), self.assertRaises(suite.bench.BenchmarkError):
                suite.check_slow(dict(sample, slow=slow | change), 10, 4, 3)
        batched = dict(sample, uniform=True, small_readers=3, queue_waits=2)
        for bad in (None, slow, slow | dict(peers_before_resume=0, staged_before_resume=0,
                                             peer_wait_nanos=[9, 0])):
            with self.assertRaises(suite.bench.BenchmarkError):
                suite.check_slow(dict(batched, slow=bad), 10, 4, 3)
        suite.check_slow(dict(batched, queue_timeouts=2, slow=slow.copy()), 10, 4, 3)
        with self.assertRaises(suite.bench.BenchmarkError):
            suite.check_slow(data, None, 4, 3)

    def test_probe_rejects_mismatched_imports_and_inconsistent_counts(self):
        edits = {"register.staging": 1, "release": 1, "chunk": 2, "blob+chunk": 6, "object": 1}
        counts = dict(ledger_edits=edits, opening=False, window_ms=0, file_concurrency=16,
                      chunks=128, chunk_batches=8, batch=False, uniform=False, queue_waits=0,
                      queue_bound_ms=0, queue_bypasses=0, queue_timeouts=0,
                      pin_gets=1, pin_puts=16, waits=0, grouped=False, small_readers=0, eof_waits=0,
                      root="root", import_nanos=100, chunk_only_batches=2, pack_puts=1, reuse=False)
        def output(**changes):
            return "pin_window " + json.dumps(counts | changes) + "\ntest result: ok. 1 passed;\n"

        expected = ("root", 128)
        self.assertEqual(suite.parse_sample(output(), 16, "0ms", None, 128), counts)
        suite.parse_sample(output(window_ms=4, waits=8), 16, "4ms", expected, 128)
        reuse = dict(reuse=True, pack_puts=0)
        suite.parse_sample(output(**reuse), 16, "reuse", expected, 128)
        for changes in (dict(pack_puts=1), dict(reuse=False), dict(waits=1), dict(grouped=True)):
            with self.subTest(changes=changes), self.assertRaises(suite.bench.BenchmarkError):
                suite.parse_sample(output(**(reuse | changes)), 16, "reuse", expected, 128)
        batch = dict(batch=True, small_readers=128, queue_waits=120)
        suite.parse_sample(output(**batch), 16, "batch", expected, 128)
        for changes in (dict(batch=False), dict(queue_waits=-1), dict(queue_waits=129),
                        dict(eof_waits=1), dict(waits=1), dict(file_concurrency=1)):
            with self.subTest(changes=changes), self.assertRaises(suite.bench.BenchmarkError):
                suite.parse_sample(output(**(batch | changes)), changes.get("file_concurrency", 16),
                                   "batch", expected, 128)
        uniform = dict(batch=True, uniform=True, small_readers=112, queue_waits=105)
        suite.parse_sample(output(**uniform), 16, "uniform", expected, 127, (112, 105))
        for changes in (dict(uniform=False), dict(batch=False), dict(small_readers=127),
                        dict(queue_waits=104), dict(eof_waits=1)):
            with self.subTest(changes=changes), self.assertRaises(suite.bench.BenchmarkError):
                suite.parse_sample(output(**(uniform | changes)), 16, "uniform", expected, 127,
                                   (112, 105))
        bounded = uniform | dict(queue_bound_ms=4, queue_waits=102, queue_bypasses=3, queue_timeouts=12)
        suite.parse_sample(output(**bounded), 16, "bounded", expected, 127, (112, 105))
        for change in (dict(queue_bound_ms=0), dict(queue_timeouts=103), dict(queue_timeouts=-1),
                       dict(queue_bypasses=2), dict(queue_bypasses=-1, queue_waits=106),
                       dict(queue_bypasses=99, queue_waits=6, queue_timeouts=0)):
            with self.subTest(change=change), self.assertRaises(suite.bench.BenchmarkError):
                suite.parse_sample(output(**(bounded | change)), 16, "bounded", expected, 127,
                                   (112, 105))
        with self.assertRaises(suite.bench.BenchmarkError):
            suite.parse_sample(output(**uniform, queue_timeouts=1), 16, "uniform", expected, 127,
                               (112, 105))
        grouped = dict(grouped=True, small_readers=128, eof_waits=120)
        suite.parse_sample(output(**grouped), 16, "grouped", expected, 128)
        suite.parse_sample(output(**grouped, opening=True), 16, "opening", expected, 128)
        with self.assertRaises(suite.bench.BenchmarkError):
            suite.parse_sample(output(**grouped), 16, "opening", expected, 128)
        extra = edits | {"register.metadata": 1, "release": 2}
        suite.parse_sample(output(ledger_edits=extra), 16, "0ms", expected, 128)
        for bad in (None, {}, edits | {"release": 2}, edits | {"register.staging": True},
                    edits | {"chunk": 1}, edits | {"blob+chunk": 5}, edits | {"packs": 7}):
            with self.subTest(bad=bad), self.assertRaises(suite.bench.BenchmarkError):
                suite.parse_sample(output(ledger_edits=bad), 16, "0ms", expected, 128)
        for changes in (dict(small_readers=127), dict(grouped=False), dict(waits=1),
                        dict(eof_waits=128), dict(eof_waits=-1), dict(file_concurrency=1)):
            with self.subTest(changes=changes), self.assertRaises(suite.bench.BenchmarkError):
                suite.parse_sample(output(**(grouped | changes)), changes.get("file_concurrency", 16),
                                   "grouped", expected, 128)
        for changes in (dict(window_ms=1), dict(file_concurrency=1), dict(root="other"),
                        dict(chunks=127), dict(chunks=None), dict(chunk_batches=129),
                        dict(chunk_only_batches=9), dict(chunk_only_batches=-1), dict(pack_puts=0),
                        dict(pin_puts=8), dict(pin_gets=2), dict(waits=1), dict(import_nanos=0)):
            with self.subTest(changes=changes), self.assertRaises(suite.bench.BenchmarkError):
                suite.parse_sample(output(**changes), 16, "0ms", expected, 128)
        with self.assertRaisesRegex(suite.bench.BenchmarkError, "pin_gets=2, pin_puts=16"):
            suite.parse_sample(output(pin_gets=2), 16, "0ms", expected, 128)
        for text in ("", output() * 2, output().replace("ok.", "FAILED.")):
            with self.assertRaises(suite.bench.BenchmarkError):
                suite.parse_sample(text, 16, "0ms", expected, 128)
