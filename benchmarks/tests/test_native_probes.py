import io
import json
import pathlib
import sys
import tempfile
import unittest
from unittest import mock
from benchmarks.suites import native_probes as suite


def fake_probe(root, metrics, *, corpora=None):
    probe = root / "probe"
    probe.write_text("#!" + sys.executable + "\n" + f'''import os
assert os.environ["CASITA_RAW_BLOB_BENCH_BLOBS"] == "4096"
if {corpora is not None}:
    assert os.environ["CASITA_S3WAL_CHECKPOINT_CORPORA"] == {corpora!r}
print({metrics!r})
print("test result: ok. 1 passed; 0 failed;")
''')
    probe.chmod(0o755)
    return probe


class NativeProbeTests(unittest.TestCase):
    def test_s3wal_publication_requires_every_checkpoint_case(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            output = root / "report.json"
            arguments = ["--probe", "s3wal-publication-checkpoints", "--blobs", "4096",
                         "--repetitions", "1", "--output", str(output), "--probe-binary"]
            corpora = [512, 8080, 8081, 8192, 131072]
            fields = dict(checkpoint_shards=1, checkpoint_blocks=2, after_nanos=9,
                          after_shard_puts=0, after_shard_reads=2, after_shard_gets=1, validated=1)
            batch_fields = dict(fields, checkpoint_commits=8, before_nanos=7, before_shard_puts=0,
                                before_shard_reads=0, before_shard_gets=0)
            corpus_fields = dict(fields, checkpoint_commits=0, republish_nanos=5,
                                 republish_shard_puts=0, republish_shard_reads=4, republish_shard_gets=0,
                                 rooting_nanos=6, rooting_shard_puts=0, rooting_shard_reads=1, rooting_shard_gets=0)
            cases = {f"b{batch}": batch_fields for batch in (511, 512, 513)}
            cases.update({f"c{corpus}": corpus_fields for corpus in corpora})
            cases["c8080"] = dict(corpus_fields, checkpoint_commits=1)

            def metrics_for(cases):
                return " ".join(
                    f"s3wal_{case}_{temperature}_{field} {value}"
                    for case, metrics in cases.items()
                    for temperature in ("warm", "reopened")
                    for field, value in metrics.items()
                )

            complete = metrics_for(cases)
            for missing in ("s3wal_b513_reopened_validated 1", "s3wal_b511_warm_before_nanos 7",
                            "s3wal_c512_reopened_checkpoint_blocks 2", "s3wal_c8080_warm_after_shard_puts 0",
                            "s3wal_c8081_warm_checkpoint_commits 0", "s3wal_c131072_reopened_after_nanos 9",
                            "s3wal_c8192_warm_checkpoint_shards 1", "s3wal_b512_warm_after_shard_gets 1",
                            "s3wal_c512_reopened_rooting_shard_reads 1",
                            "s3wal_c8192_reopened_republish_nanos 5", "s3wal_c131072_warm_rooting_nanos 6"):
                binary = fake_probe(root, complete.replace(missing, ""))
                with self.assertRaisesRegex(suite.common.BenchmarkError, "missing or invalid checkpoint case"):
                    suite.main(arguments + [str(binary)])
                self.assertFalse(output.exists())
            for field, value in (("c8080_warm_checkpoint_commits 1", "0"),
                                 ("c8081_reopened_checkpoint_commits 0", "1")):
                binary = fake_probe(root, complete.replace(field, field[:-1] + value))
                with self.assertRaisesRegex(suite.common.BenchmarkError, "straddles the delta limit"):
                    suite.main(arguments + [str(binary)])
                self.assertFalse(output.exists())
            binary = fake_probe(root, complete)
            self.assertEqual(suite.main(arguments + [str(binary)]), 0)
            report = json.loads(output.read_text())
            metrics = report["samples"][0]["metrics"]
            self.assertEqual(metrics["s3wal_b511_warm_before_nanos"], 7)
            self.assertEqual(metrics["s3wal_b513_reopened_after_nanos"], 9)
            self.assertEqual(metrics["s3wal_c131072_reopened_after_nanos"], 9)
            self.assertEqual(metrics["s3wal_c8192_warm_republish_nanos"], 5)
            self.assertEqual(metrics["s3wal_c8192_warm_rooting_nanos"], 6)
            self.assertEqual(report["configuration"]["checkpoint_corpora"], corpora)

            selected = {case: fields for case, fields in cases.items() if case.startswith("b") or case == "c8192"}
            binary = fake_probe(root, metrics_for(selected), corpora="8192")
            custom = ["--checkpoint-corpora", "8192", *arguments, str(binary)]
            self.assertEqual(suite.main(custom), 0)
            self.assertEqual(json.loads(output.read_text())["configuration"]["checkpoint_corpora"], [8192])
            for invalid in ("", "0", "511", "8192,8192", "8192,many"):
                with self.subTest(invalid=invalid), mock.patch("sys.stderr", io.StringIO()):
                    with self.assertRaises(SystemExit):
                        suite.main(["--checkpoint-corpora", invalid, *arguments, str(binary)])

    def test_s3wal_checkpoint_memory_requires_all_budgets_and_witness_counts(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            output = root / "report.json"
            arguments = ["--probe", "s3wal-checkpoint-memory", "--blobs", "4096",
                         "--repetitions", "1", "--output", str(output), "--probe-binary"]
            cases = {f"{phase}_{links}_links_{budget}_mib": links
                     for links in (1, 64) for budget in suite.S3WAL_MEMORY_BUDGETS for phase in ("walk", "retain")}
            metrics = "memory_validated 1 largest_shard_bytes 9000000 parent_bytes 70000000 " + " ".join(
                f"{case}_nanos 9 {case}_shard_reads 16 {case}_shard_gets 0 "
                f"{case}_peak_records 1 {case}_peak_links {links}"
                for case, links in cases.items()
            )
            for links in (1, 64):
                for count, reads in ((511, 1), (512, 1), (513, 2)):
                    for phase in ("record", "replay"):
                        case = f"{phase}_{count}_links_{links}"
                        metrics += (f" {case}_nanos 9 {case}_shard_reads {reads} {case}_shard_gets 0"
                                    f" {case}_peak_records 0 {case}_peak_links 0")
            metrics += " parents_3_shards_bytes 14000000 parents_4_shards_bytes 19000000"
            for case, shards, count, order, phase in suite.checkpoint_order_cases():
                reads = shards + (phase == "walk")
                metrics += (f" {case}_nanos 9 {case}_shard_reads {reads} {case}_shard_gets {reads}"
                            f" {case}_peak_records 512 {case}_peak_links 28736")
            tokens = iter(metrics.split())
            valid = {name: int(value) for name, value in zip(tokens, tokens)}
            suite.validate_checkpoint_memory(valid | dict(replay_513_links_64_peak_records=512,
                                                         replay_513_links_64_peak_links=32768,
                                                         walk_interleaved_4_shards_shard_reads=49))
            for regression in (dict(compare_interleaved_4_shards_shard_gets=3),
                               dict(walk_ordered_4_shards_1025_parents_peak_links=65536),
                               dict(replay_513_links_64_shard_reads=0)):
                with self.subTest(regression), self.assertRaisesRegex(suite.common.BenchmarkError, "s3wal"):
                    suite.validate_checkpoint_memory(valid | regression)
            for missing in ("memory_validated 1", "largest_shard_bytes 9000000", "parent_bytes 70000000",
                            "parents_3_shards_bytes 14000000", "parents_4_shards_bytes 19000000",
                            "compare_ordered_3_shards_peak_links 28736", "compare_interleaved_4_shards_shard_gets 4",
                            "walk_ordered_4_shards_shard_reads 5", "walk_interleaved_3_shards_peak_records 512",
                            "walk_1_links_16_mib_nanos 9", "retain_64_links_16_mib_peak_records 1",
                            "walk_ordered_4_shards_511_parents_nanos 9",
                            "compare_interleaved_4_shards_1025_parents_shard_reads 4",
                            "record_511_links_1_peak_links 0", "replay_512_links_64_peak_records 0",
                            "record_513_links_64_shard_gets 0"):
                binary = fake_probe(root, metrics.replace(missing, ""))
                with self.assertRaisesRegex(suite.common.BenchmarkError, "s3wal"):
                    suite.main(arguments + [str(binary)])
                self.assertFalse(output.exists())
            self.assertEqual(suite.main(arguments + [str(fake_probe(root, metrics))]), 0)

    def test_s3wal_checkpoint_replay_requires_decoded_tails_and_both_sizes(self):
        metrics = {"replay_validated": 1}
        for size in (1048575, 1048576):
            case = f"catalog_{size}"
            metrics.update({case + "_bytes": size, case + "_nanos": 1,
                            case + "_shard_reads": 0, case + "_shard_gets": 0})
        for count in (511, 512, 513):
            for links in (0, 8):
                for commits in (1, 8):
                    case = f"objects_{count}_links_{links}_tail_{commits}"
                    metrics.update({case + "_bytes": 60000, case + "_nanos": 1,
                                    case + "_shard_reads": commits if commits > 1 or count <= 512 else 2,
                                    case + "_shard_gets": 0})
        suite.validate_checkpoint_replay(metrics)
        for regression in (dict(replay_validated=0), dict(catalog_1048576_bytes=1048577),
                           dict(objects_513_links_8_tail_1_bytes=1048577),
                           dict(objects_511_links_0_tail_8_shard_reads=1)):
            with self.subTest(regression), self.assertRaises(suite.common.BenchmarkError):
                suite.validate_checkpoint_replay(metrics | regression)

    def test_s3wal_traversal_requires_walks_witnesses_and_retention(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            output = root / "report.json"
            arguments = ["--probe", "s3wal-checkpoint-traversal", "--blobs", "4096",
                         "--repetitions", "1", "--output", str(output), "--probe-binary"]
            cases = ["walk_511_links_1", "walk_512_links_1", "walk_513_links_1",
                     "walk_8192_links_1", "walk_513_links_64", "retain_1023", "retain_1024",
                     "retain_1025", "retain_2047", "retain_2048", "retain_2049"]
            cases += [f"witness_{count}_links_{links}" for count in (511, 512, 513) for links in (1, 64)]
            metrics = "traversal_validated 1 " + " ".join(
                f"{case}_nanos 9 {case}_shard_reads 1 {case}_shard_gets 0" for case in cases
            )
            for missing in ("traversal_validated 1", "walk_513_links_64_nanos 9",
                            "witness_511_links_1_nanos 9", "witness_512_links_64_shard_gets 0",
                            "witness_513_links_64_shard_reads 1", "retain_2047_shard_reads 1"):
                binary = fake_probe(root, metrics.replace(missing, ""))
                with self.assertRaisesRegex(suite.common.BenchmarkError, "incomplete s3wal traversal"):
                    suite.main(arguments + [str(binary)])
                self.assertFalse(output.exists())
            self.assertEqual(suite.main(arguments + [str(fake_probe(root, metrics))]), 0)

    def test_raw_blob_closures_requires_every_batch_to_be_full(self):
        with tempfile.TemporaryDirectory() as directory:
            output = pathlib.Path(directory) / "report.json"
            with mock.patch.object(suite, "build_probe_binary") as build, \
                    mock.patch("sys.stderr", new_callable=io.StringIO) as stderr, \
                    self.assertRaises(SystemExit) as raised:
                suite.main(["--probe", "raw-blob-closures", "--blobs", "4095", "--output", str(output)])
            self.assertEqual(raised.exception.code, 2)
            self.assertIn("--blobs must be at least 4096", stderr.getvalue())
            build.assert_not_called()
            self.assertFalse(output.exists())

    def test_raw_blob_closures_requires_s3wal_cases(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            output = root / "report.json"
            arguments = ["--probe", "raw-blob-closures", "--blobs", "4096", "--repetitions", "1",
                         "--output", str(output), "--probe-binary"]
            without = fake_probe(root, "raw_blob_blobs 4096 memory_b512_constructed_publish_nanos 7")
            with self.assertRaisesRegex(suite.common.BenchmarkError, "lacks the s3 feature"):
                suite.main(arguments + [str(without)])
            with_s3wal = fake_probe(root, "raw_blob_blobs 4096 s3wal_b512_constructed_fragment_puts 3")
            self.assertEqual(suite.main(arguments + [str(with_s3wal)]), 0)
            report = json.loads(output.read_text())
            self.assertEqual(report["samples"][0]["metrics"]["s3wal_b512_constructed_fragment_puts"], 3)


if __name__ == "__main__":
    unittest.main()
