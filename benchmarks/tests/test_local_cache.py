import pathlib
import sqlite3
import tempfile
import unittest

from benchmarks import all as runner
from benchmarks.suites import local_cache as suite
from benchmarks.suites.repository import BenchmarkError


class LocalCacheTests(unittest.TestCase):
    def test_build_and_boundaries(self):
        commands = runner.build_commands(["local-cache"], pathlib.Path("/work"))
        self.assertIn("local_cache", commands[0])
        args = runner.suite_arguments("local-cache", pathlib.Path("/bin"), "smoke", 2)
        self.assertIn("/bin/local_cache", args)
        workloads = list(suite.cases("standard"))
        for n in (100, 1000, 2000, 10000, 100000):
            for size in (0, 256, 1024, 4096, 16384):
                self.assertIn(("cache", n, size, 1536), workloads)
        self.assertIn(("sorted", 100000, 256, 1536), workloads)
        self.assertIn(("layout", 100000, 256, 1536), workloads)
        for width in (15, 16, 17, 31, 32, 33, 63, 64, 65, 66):
            self.assertIn(("cache", 2150, 0, width), workloads)

    def test_refresh_requires_matching_batches_checkpoints_and_readback(self):
        for profile in ("smoke", "standard"):
            self.assertIn(("refresh", 2150, 0, 22), suite.cases(profile))
        for width in (31, 32, 33):
            self.assertIn(("refresh", 2150, 0, width), suite.cases("standard"))
        samples = [dict(operation="insert", records=23), dict(operation="flush-insert", wal_bytes=0)]
        for op in ("unchanged", "changed"):
            samples.extend(dict(operation=op, records=count) for count in (22, 1))
            samples.append(dict(operation="flush-" + op, wal_bytes=0))
            samples.append(dict(operation="read-" + op, records=23))
        result = dict(correctness="passed", samples=samples)
        suite.check("refresh", 23, result)
        for i in range(len(samples)):
            with self.assertRaises(BenchmarkError):
                suite.check("refresh", 23, dict(result, samples=samples[:i] + samples[i + 1:]))
        samples[-2]["wal_bytes"] = 4096
        with self.assertRaises(BenchmarkError):
            suite.check("refresh", 23, result)

    def test_spilled_pages_count_toward_the_checkpoint_limit(self):
        boundaries = []
        for limit, pages, reserve in ((1000, range(999, 1002), False),
                                      (1001, range(1001, 1003), False),
                                      (2000, [1900, 1901, 1902, 1903, 1999], False),
                                      (2000, range(1999, 2002), True)):
            for n in pages:
                spilled = 1024 if n >= 1902 and not reserve else 0
                boundaries.append(dict(limit=limit, pages=n, reserve=reserve, spilled=spilled,
                                       frames=n + spilled, automatic=n + spilled > limit))
        result = dict(wal_autocheckpoint=1000, boundaries=boundaries)
        suite.check_checkpoints(result)
        first_spill = next(row for row in boundaries if row["spilled"])
        first_spill["automatic"] = False
        with self.assertRaises(BenchmarkError):
            suite.check_checkpoints(result)
        first_spill.update(spilled=0, frames=first_spill["pages"])
        with self.assertRaises(BenchmarkError):
            suite.check_checkpoints(result)

    def test_lookup_shapes_check_hits_and_returned_rows(self):
        for profile in ("smoke", "standard"):
            self.assertIn(("lookup", 2048, 768, 1), suite.cases(profile))
        samples = [
            dict(operation=shape + "-" + workload, width=width, statements=2048 // width,
                 hits=hits, returned=2048 if shape == "left" else hits)
            for width in (16, 32, 64)
            for shape in ("left", "cross", "union")
            for workload, hits in (("hit", 2048), ("mixed", 1024), ("miss", 0))
        ]
        result = {"correctness": "passed", "samples": samples}
        with self.assertRaises(BenchmarkError):
            suite.check("lookup", 2048, result)
        result["transactions"] = [dict(cached=flag, transactions=2048) for flag in (True, False)]
        suite.check("lookup", 2048, result)
        samples[-1]["returned"] = 2048
        with self.assertRaises(BenchmarkError):
            suite.check("lookup", 2048, result)

    def test_ordered_population_matrix(self):
        smoke = list(suite.cases("smoke"))
        standard = list(suite.cases("standard"))
        for mode in ("cache", "planned", "planned-all", "lazy"):
            self.assertIn((mode, 2150, 256, 1536), smoke)
            for count in (10000, 100000):
                self.assertIn((mode, count, 256, 1536), standard)
        for mode in ("planned-all", "lazy"):
            for count, size in ((2150, 0), (100000, 1024), (10000, 4096)):
                self.assertIn((mode, count, size, 1536), standard)
        for mode in ("planned", "planned-all", "lazy"):
            for n in (2047, 2048, 2049):
                self.assertIn((mode, n, 256, 2048), standard)
            for n in (1015, 1016, 1017):
                self.assertIn((mode, n, 4096, 1536), standard)

    def test_replanning_covers_both_replacements(self):
        samples = [{"operation": op, "records": 1}
                   for op in ("insert", "unchanged", "changed", "edit", "verify", "trim", "plan")]
        samples.extend({"operation": op, "width": width}
                       for op in ("hit", "miss", "mixed", "snapshot")
                       for width in (15, 16, 17, 31, 32, 33, 64, 256, 1024))
        samples.append({"operation": "flush", "wal_bytes": 0})
        result = {"samples": samples, "correctness": "passed"}
        suite.check("planned", 1, result)
        with self.assertRaises(BenchmarkError):
            suite.check("planned-all", 1, result)
        samples.extend([{"operation": "plan", "records": 1}] * 2)
        suite.check("planned-all", 1, result)
        with self.assertRaises(BenchmarkError):
            suite.check("lazy", 1, result)
        result["population"] = [dict(operation=op, records=1) for op in ("insert", "unchanged", "changed")]
        suite.check("lazy", 1, result)
        result["population"][1]["records"] = 0
        with self.assertRaises(BenchmarkError):
            suite.check("lazy", 1, result)

    def test_missing_work_and_double_winners_fail(self):
        with self.assertRaises(BenchmarkError):
            suite.check("cache", 100, {"correctness": "passed", "samples": [
                {"operation": "insert", "records": 99}]})
        with self.assertRaises(BenchmarkError):
            suite.check("processes", 32, {"correctness": "passed", "samples": [
                {"operation": "race", "won": True}] * 2 + [{"operation": "writer"}] * 16})

    def test_tail_latency_requires_enough_samples(self):
        for count in (1, 2, 19, 20, 99, 100):
            row, = suite.summarize([{"operation": "read", "calls_ns": list(range(1, count + 1)),
                                     "records": count}])
            self.assertEqual("p95_ns" in row, count >= 20)
            self.assertEqual("p99_ns" in row, count >= 100)

    def test_recent_trim_only_seeds_a_new_fixture(self):
        with tempfile.TemporaryDirectory() as directory:
            work = pathlib.Path(directory)
            with suite.recent_trim(work, False):
                self.assertFalse((work / "repo").exists())
            with suite.recent_trim(work, True):
                self.assertTrue((work / "repo/.casita-cache-trim").is_file())
            with self.assertRaises(FileExistsError), suite.recent_trim(work, True):
                pass

    def test_sync_trace(self):
        calls = suite.trace_calls("123 12.000000 fsync(7</repo/casita.sqlite-wal>) = 0 <0.001000>")
        self.assertEqual(calls, [[12000000000, "fsync", "casita.sqlite-wal", 1000000]])

    def test_overlapping_sync_calls(self):
        trace = ("123 12.000000 fsync(7</repo/casita.sqlite-wal> <unfinished ...>\n"
                 "124 12.200000 fdatasync(5</repo/casita.sqlite>) = 0 <0.001000>\n"
                 "123 12.300000 <... fsync resumed>) = 0 <0.300000>\n")
        self.assertEqual(suite.trace_calls(trace)[1], [12000000000, "fsync", "casita.sqlite-wal", 300000000])
        with self.assertRaises(BenchmarkError):
            suite.trace_calls(trace.split("123 12.300")[0])

    def test_offline_layout_checks_binary_keys_and_live_wal(self):
        with tempfile.TemporaryDirectory() as directory:
            work = pathlib.Path(directory)
            repo = work / "repo"
            repo.mkdir()
            path = repo / "casita.sqlite"
            db = sqlite3.connect(path)
            db.execute("CREATE TABLE metadata_records(namespace TEXT,key BLOB,value BLOB,"
                       "PRIMARY KEY(namespace,key))")
            for key in [b"", b"\0\xff", b"key"]:
                db.execute("INSERT INTO metadata_records VALUES (?,?,?)", ("example.eval.v1", key, b"value"))
                db.execute("INSERT INTO metadata_records VALUES (?,?,?)",
                           ("casita.record-retention.v1", b"example.eval.v1\0" + key, bytes(40)))
            db.commit()
            db.close()
            result = suite.layout(work, 3)
            for name in ("vacuum", "combined", "integer", "without-rowid"):
                self.assertGreater(result["layouts"][name]["bytes"], 0)
            (repo / "casita.sqlite-wal").write_bytes(b"unfinished")
            with self.assertRaises(BenchmarkError):
                suite.layout(work, 3)

    def test_allocator_counts_and_incomplete_instrumentation(self):
        result = suite.heap_usage("heap total: 345, heap peak: 134\n malloc| 40\n"
                                  " calloc| 3\nrealloc| 1\n free| 43")
        self.assertEqual(result["malloc"], 40)
        self.assertEqual(result["peak_bytes"], 134)
        with self.assertRaises(BenchmarkError):
            suite.heap_usage("library not found")
