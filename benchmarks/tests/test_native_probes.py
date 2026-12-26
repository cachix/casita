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
    def test_staging_bounds_pin_edits_across_checkpoint_rollover(self):
        metrics = {}
        for prior in (0, 1, 8, 9):
            metrics[f"staging_{prior}_gets"] = int(prior == 0)
            metrics[f"staging_{prior}_puts"] = 1
            metrics[f"staging_{prior}_shards"] = int(prior == 9)
        suite.validate_staging(metrics)
        for key, value in (("staging_0_gets", 0), ("staging_0_gets", 2), ("staging_1_gets", 1),
                           ("staging_8_gets", 1), ("staging_9_gets", 1),
                           ("staging_1_puts", 0), ("staging_8_puts", 2),
                           ("staging_8_shards", 1), ("staging_9_shards", 0)):
            with self.subTest(key=key), self.assertRaises(suite.common.BenchmarkError):
                suite.validate_staging({**metrics, key: value})
        for key in metrics:
            with self.subTest(missing=key), self.assertRaises(suite.common.BenchmarkError):
                suite.validate_staging({k: v for k, v in metrics.items() if k != key})

    def test_recovered_append_requires_one_publication_per_import(self):
        metrics = {}
        for case in ("0_0", "0_1", "7_1", "8_1"):
            for key in ("generations", "fragments", "manifests"):
                metrics[f"recovered_{case}_{key}"] = 1 if case == "0_0" else 2
            metrics[f"recovered_{case}_conflicts"] = 1
        suite.validate_recovered_append(metrics)
        for key in metrics:
            with self.subTest(key=key):
                incomplete = metrics.copy()
                del incomplete[key]
                with self.assertRaises(suite.common.BenchmarkError):
                    suite.validate_recovered_append(incomplete)
                with self.assertRaises(suite.common.BenchmarkError):
                    suite.validate_recovered_append({**metrics, key: metrics[key] + 1})

    def test_s3wal_publication_requires_every_checkpoint_case(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            output = root / "report.json"
            arguments = ["--probe", "s3wal-publication-checkpoints", "--blobs", "4096",
                         "--repetitions", "1", "--output", str(output), "--probe-binary"]
            corpora = [512, 8080, 8081, 8192, 131072]
            fields = dict(checkpoint_shards=1, checkpoint_blocks=2, after_nanos=9,
                          after_shard_puts=0, after_shard_reads=1, validated=1)
            batch_fields = dict(fields, checkpoint_commits=8, before_nanos=7, before_shard_puts=0,
                                before_shard_reads=0, before_shard_gets=0)
            corpus_fields = dict(fields, checkpoint_commits=0, republish_nanos=5,
                                 republish_shard_puts=0, republish_shard_reads=1, republish_shard_gets=0,
                                 rooting_nanos=6, rooting_shard_puts=0, rooting_shard_reads=1, rooting_shard_gets=0)
            cases = {f"b{batch}": batch_fields for batch in (511, 512, 513)}
            cases.update({f"c{corpus}": corpus_fields for corpus in corpora})
            cases["b513"] = dict(batch_fields, after_shard_reads=2)
            cases["c131072"] = dict(corpus_fields, after_shard_reads=7, republish_shard_reads=7)
            cases["c8080"] = dict(corpus_fields, checkpoint_commits=1)

            def metrics_for(cases):
                result = {}
                for case, fields in cases.items():
                    for temperature in ("warm", "reopened"):
                        prefix = f"s3wal_{case}_{temperature}_"
                        result.update({prefix + field: value for field, value in fields.items()})
                        gets = 7 if case == "c131072" else 1
                        result[prefix + "after_shard_gets"] = gets if temperature == "reopened" else 0
                return result

            def probe_output(metrics):
                return " ".join(f"{field} {value}" for field, value in metrics.items())

            metrics = metrics_for(cases)
            for regression in (dict(s3wal_b511_warm_before_shard_reads=1),
                               dict(s3wal_b513_reopened_after_shard_reads=3),
                               dict(s3wal_b512_warm_after_shard_gets=1),
                               dict(s3wal_c8081_reopened_after_shard_gets=0),
                               dict(s3wal_c8192_warm_after_shard_reads=1024),
                               dict(s3wal_c512_reopened_republish_shard_reads=2560),
                               dict(s3wal_c131072_reopened_after_shard_gets=6),
                               dict(s3wal_c131072_warm_republish_shard_gets=1),
                               dict(s3wal_c512_warm_rooting_shard_reads=0),
                               dict(s3wal_c512_reopened_rooting_shard_gets=1),
                               dict(s3wal_c8080_warm_after_shard_puts=1)):
                with self.subTest(regression), self.assertRaises(suite.common.BenchmarkError):
                    suite.validate_checkpoint_publication(metrics | regression, corpora)

            complete = probe_output(metrics)
            for missing in ("s3wal_b513_reopened_validated 1", "s3wal_b511_warm_before_nanos 7",
                            "s3wal_c512_reopened_checkpoint_blocks 2", "s3wal_c8080_warm_after_shard_puts 0",
                            "s3wal_c8081_warm_checkpoint_commits 0", "s3wal_c131072_reopened_after_nanos 9",
                            "s3wal_c8192_warm_checkpoint_shards 1", "s3wal_b512_warm_after_shard_gets 0",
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

            selected = {case: fields for case, fields in cases.items() if case.startswith("b")}
            selected["c9000"] = dict(corpus_fields, after_shard_reads=4)
            binary = fake_probe(root, probe_output(metrics_for(selected)), corpora="9000")
            custom = ["--checkpoint-corpora", "9000", *arguments, str(binary)]
            self.assertEqual(suite.main(custom), 0)
            self.assertEqual(json.loads(output.read_text())["configuration"]["checkpoint_corpora"], [9000])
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
            metrics = "memory_validated 1 largest_shard_bytes 9000000 parent_bytes 70000000"
            for budget, walk, retain in ((8, 64, 840), (16, 96, 900), (32, 224, 840), (64, 448, 840)):
                for links in (1, 64):
                    for phase, peak in (("walk", walk), ("retain", 960 if links == 1 else retain)):
                        case = f"{phase}_{links}_links_{budget}_mib"
                        metrics += (f" {case}_nanos 9 {case}_shard_reads 16 {case}_shard_gets 0"
                                    f" {case}_peak_records {peak} {case}_peak_links {links * peak}")
            for links in (1, 64):
                for count, reads in ((511, 1), (512, 1), (513, 2)):
                    for phase in ("record", "replay"):
                        case = f"{phase}_{count}_links_{links}"
                        metrics += (f" {case}_nanos 9 {case}_shard_reads {reads} {case}_shard_gets 0"
                                    f" {case}_peak_records 0 {case}_peak_links 0")
            metrics += " parents_3_shards_bytes 14000000 parents_4_shards_bytes 19000000"
            # Parent reads for walks and comparisons, parent GETs, peak parents.
            ordered = {511: (4, 4, 4, 384), 512: (4, 4, 4, 384), 513: (4, 5, 4, 385),
                       1024: (4, 4, 4, 512), 1025: (6, 6, 4, 512)}
            interleaved = {511: (4, 4, 4, 384), 512: (4, 4, 4, 384), 513: (5, 5, 5, 384),
                           1024: (8, 8, 8, 384), 1025: (9, 9, 9, 384)}
            for order, wide in (("ordered", ordered), ("interleaved", interleaved)):
                cases = {"3_shards": (3, 3, 3, 48), "4_shards": (4, 4, 4, 36)}
                cases.update({f"4_shards_{count}_parents": values for count, values in wide.items()})
                for suffix, (walk, compare, gets, peak) in cases.items():
                    for phase, reads, cold in (("walk", walk + 1, gets + 1), ("compare", compare, gets)):
                        case = f"{phase}_{order}_{suffix}"
                        metrics += (f" {case}_nanos 9 {case}_shard_reads {reads} {case}_shard_gets {cold}"
                                    f" {case}_peak_records {peak} {case}_peak_links {peak * 64}")
            tokens = iter(metrics.split())
            valid = {name: int(value) for name, value in zip(tokens, tokens)}
            for regression in (dict(compare_interleaved_4_shards_shard_gets=3),
                               dict(walk_ordered_4_shards_1025_parents_peak_links=65536),
                               dict(compare_ordered_4_shards_513_parents_shard_gets=5),
                               dict(walk_interleaved_4_shards_1024_parents_shard_reads=10),
                               dict(walk_interleaved_4_shards_512_parents_peak_records=512,
                                    walk_interleaved_4_shards_512_parents_peak_links=32768),
                               dict(walk_64_links_16_mib_peak_records=512, walk_64_links_16_mib_peak_links=32768),
                               dict(retain_64_links_16_mib_peak_records=960, retain_64_links_16_mib_peak_links=61440),
                               dict(retain_1_links_8_mib_shard_reads=17),
                               dict(replay_513_links_64_peak_records=1, replay_513_links_64_peak_links=64),
                               dict(replay_513_links_64_shard_reads=3)):
                with self.subTest(regression), self.assertRaisesRegex(suite.common.BenchmarkError, "s3wal"):
                    suite.validate_checkpoint_memory(valid | regression)
            for missing in ("memory_validated 1", "largest_shard_bytes 9000000", "parent_bytes 70000000",
                            "parents_3_shards_bytes 14000000", "parents_4_shards_bytes 19000000",
                            "compare_ordered_3_shards_peak_links 3072", "compare_interleaved_4_shards_shard_gets 4",
                            "walk_ordered_4_shards_shard_reads 5", "walk_interleaved_3_shards_peak_records 48",
                            "walk_1_links_8_mib_nanos 9", "retain_64_links_16_mib_peak_records 900",
                            "walk_64_links_32_mib_peak_links 14336", "retain_1_links_64_mib_shard_reads 16",
                            "walk_ordered_4_shards_511_parents_nanos 9",
                            "compare_interleaved_4_shards_1025_parents_shard_reads 9",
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
            cases = {"walk_511_links_1": 2, "walk_512_links_1": 2, "walk_513_links_1": 3,
                     "walk_8192_links_1": 17, "walk_513_links_64": 3, "retain_1023": 1,
                     "retain_1024": 1, "retain_1025": 2, "retain_2047": 2, "retain_2048": 1,
                     "retain_2049": 1}
            for links in (1, 64):
                cases.update({f"witness_{count}_links_{links}": reads
                              for count, reads in ((511, 1), (512, 1), (513, 2))})
            metrics = {"traversal_validated": 1}
            for case, gets in (("buffer_short", 2), ("buffer_exact", 1)):
                metrics.update({case + "_nanos": 9, case + "_shard_reads": 2, case + "_shard_gets": gets})
            for case, reads in cases.items():
                metrics.update({case + "_nanos": 9, case + "_shard_reads": reads, case + "_shard_gets": 0})
            for case, reads in cases.items():
                for field, value in (("_shard_reads", reads + 1), ("_shard_gets", 1)):
                    with self.subTest(case=case, field=field), self.assertRaisesRegex(suite.common.BenchmarkError, case):
                        suite.validate_checkpoint_traversal(metrics | {case + field: value})
            complete = " ".join(f"{field} {value}" for field, value in metrics.items())
            for missing in ("traversal_validated 1", "buffer_short_shard_gets 2", "buffer_exact_nanos 9",
                            "walk_513_links_64_nanos 9",
                            "witness_511_links_1_nanos 9", "witness_512_links_64_shard_gets 0",
                            "witness_513_links_64_shard_reads 2", "retain_2047_shard_reads 2"):
                binary = fake_probe(root, complete.replace(missing, ""))
                with self.assertRaisesRegex(suite.common.BenchmarkError, "s3wal"):
                    suite.main(arguments + [str(binary)])
                self.assertFalse(output.exists())
            self.assertEqual(suite.main(arguments + [str(fake_probe(root, complete))]), 0)

    def test_build_cache_batches_compare_every_recovery_goal(self):
        metrics = {"cache_iterations": 1}
        for count in (1024, 4096):
            for schedule, first in (("doubling", [1, 3, 7, 15, 31, 63, 127]), ("paired", [1, 7, 31, 127])):
                prefix = f"cache_{count}_{schedule}_i0_"
                for phase in ("publication", "narrow", "checkout", "cleanup"):
                    metrics[prefix + phase + "_nanos"] = 1
                checkpoints = [*first, *range(255, count, 256), count]
                for i, released in enumerate(checkpoints, 1):
                    metrics[f"{prefix}through_{released}_nanos"] = i * 10
                metrics[prefix + "eviction_nanos"] = len(checkpoints) * 10
                metrics[prefix + "vacuums"] = len(checkpoints)
                metrics[prefix + "retained_objects"] = 64

        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            output = root / "report.json"
            binary = fake_probe(root, "\n".join(f"{key} {value}" for key, value in metrics.items()))
            suite.main(["--probe", "build-cache-batches", "--iterations", "1", "--blobs", "4096",
                        "--repetitions", "1", "--output", str(output), "--probe-binary", str(binary)])
            recovery = json.loads(output.read_text())["samples"][0]["recovery"]
        for count in (1024, 4096):
            rows = recovery[f"cache_{count}_i0"]
            self.assertEqual([(r["first_goal"], r["last_goal"], r["additional_roots"])
                              for r in rows if r["additional_roots"]], [(2, 3, 4), (8, 15, 16), (32, 63, 64)])
            self.assertEqual([n for r in rows for n in range(r["first_goal"], r["last_goal"] + 1)],
                             list(range(1, count + 1)))
            self.assertEqual(rows[0]["paired"], rows[0]["doubling"])
            self.assertEqual(rows[1]["paired"], dict(released=7, vacuums=2, elapsed_nanos=20))
            self.assertEqual(rows[-1]["paired"]["released"], count)
            self.assertEqual(rows[-1]["doubling"]["vacuums"] - rows[-1]["paired"]["vacuums"], 3)

        prefix = "cache_1024_paired_i0_"
        for field in ("vacuums", "retained_objects"):
            with self.assertRaises(suite.common.BenchmarkError):
                suite.build_cache_metrics(metrics | {prefix + field: 0}, 1, batches=True)
        for field in ("through_3_nanos", "through_7_nanos", "eviction_nanos"):
            with self.assertRaises(suite.common.BenchmarkError):
                suite.batch_recovery(metrics | {prefix + field: 1}, 1)
        del metrics[prefix + "through_7_nanos"]
        with self.assertRaises(suite.common.BenchmarkError):
            suite.batch_recovery(metrics, 1)

    def test_build_cache_reports_every_hold_and_repetition(self):
        metrics = {"running": 1, "cache_iterations": 2}
        for count in (1024, 4096):
            for iteration in range(2):
                for scope in ("snapshot", "selected"):
                    prefix = f"cache_{count}_{scope}_i{iteration}_"
                    for phase in ("publication", "eviction", "checkout", "cleanup"):
                        metrics[prefix + phase + "_nanos"] = 1
                    metrics[prefix + "vacuums"] = 12 if count == 1024 else 24
                    metrics[prefix + "retained_objects"] = count if scope == "snapshot" else 64
                    if scope == "selected":
                        metrics[prefix + "narrow_nanos"] = 2
        self.assertNotIn("running", suite.build_cache_metrics(metrics, 2))
        for key in ("cache_1024_selected_i0_narrow_nanos", "cache_4096_snapshot_i1_checkout_nanos"):
            incomplete = metrics.copy()
            del incomplete[key]
            with self.assertRaisesRegex(suite.common.BenchmarkError, "full matrix"):
                suite.build_cache_metrics(incomplete, 2)

        for key in ("cache_1024_selected_i1_retained_objects", "cache_4096_snapshot_i0_vacuums"):
            with self.assertRaisesRegex(suite.common.BenchmarkError, "full matrix"):
                suite.build_cache_metrics({**metrics, key: 0}, 2)

    def test_root_eviction_reports_publication_and_permanent_only_costs(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            output = root / "report.json"
            cases = [f"eviction_{count}_{metric} 1"
                     for count in (1, 2, 255, 256, 511, 512, 1022, 1023, 1024, 1025, 4096)
                     for metric in ("nanos", "publication_nanos", "vacuums")]
            for (used, goal), (passes, extra) in suite.EVICTION_RECOVERY.items():
                prefix = f"eviction_202_used{used}_goal{goal}_"
                cases.extend([prefix + "nanos 1", prefix + "publication_nanos 1",
                              f"{prefix}vacuums {passes}", f"{prefix}extra_roots {extra}"])
            binary = fake_probe(root, "\n".join(["running 1 test", "eviction_iterations 1",
                                                "eviction_permanent_4096_nanos 2", *cases]))
            suite.main(["--probe", "root-eviction", "--blobs", "4096", "--iterations", "1",
                        "--repetitions", "1", "--output", str(output), "--probe-binary", str(binary)])
            metrics = json.loads(output.read_text())["samples"][0]["metrics"]
            self.assertEqual(metrics["eviction_permanent_4096_nanos"], 2)
            self.assertEqual(metrics["eviction_4096_publication_nanos"], 1)
            self.assertEqual(metrics["eviction_202_used80_goal202_vacuums"], 5)
            self.assertEqual(metrics["eviction_202_used79_goal202_vacuums"], 8)
            self.assertEqual(metrics["eviction_202_used80_goal32_extra_roots"], 95)
            binary.write_text(binary.read_text().replace("goal32_extra_roots 95", "goal32_extra_roots 0"))
            with self.assertRaisesRegex(suite.common.BenchmarkError, "exact recovery counts"):
                suite.main(["--probe", "root-eviction", "--blobs", "4096", "--iterations", "1",
                            "--repetitions", "1", "--output", str(output), "--probe-binary", str(binary)])
            self.assertNotIn("running", metrics)

    def test_native_probes_reject_an_incomplete_matrix(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            output = root / "report.json"
            for probe, metrics in [
                ("root-eviction", "eviction_iterations 100 eviction_1_nanos 10"),
                ("build-cache-retention", "cache_iterations 100 cache_1024_snapshot_i0_vacuums 12"),
                ("build-cache-vacuum", "cache_iterations 100 cache_1024_snapshot_i0_vacuums 12"),
            ]:
                binary = fake_probe(root, metrics)
                with self.assertRaisesRegex(suite.common.BenchmarkError, "full matrix"):
                    suite.main(["--probe", probe, "--blobs", "4096",
                                "--repetitions", "1", "--output", str(output),
                                "--probe-binary", str(binary)])
            self.assertFalse(output.exists())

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
