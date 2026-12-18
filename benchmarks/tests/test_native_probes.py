import io
import json
import pathlib
import sys
import tempfile
import unittest
from unittest import mock
from benchmarks.suites import native_probes as suite


def fake_probe(root, metrics, *, corpora=None, groups=None):
    probe = root / "probe"
    probe.write_text("#!" + sys.executable + "\n" + f'''import os
assert os.environ["CASITA_RAW_BLOB_BENCH_BLOBS"] == "4096"
if {corpora is not None}:
    assert os.environ["CASITA_S3WAL_CHECKPOINT_CORPORA"] == {corpora!r}
if {groups is not None}:
    assert os.environ["CASITA_ROOTING_GROUPS"] == {groups!r}
print({metrics!r})
print("test result: ok. 1 passed; 0 failed;")
''')
    probe.chmod(0o755)
    return probe


class NativeProbeTests(unittest.TestCase):
    def test_checkpoint_s3_requires_all_passes_and_exact_reads(self):
        metrics = {"s3_validated": 1, "s3_working_bytes": 8192}
        for size, repeat in (("off", 8), ("half", 4), ("short", 1), ("full", 0)):
            for width in ((1, 2, 3, 4, 5, 8) if size == "off" else (8,)):
                for phase in ("cold", "repeat"):
                    case = f"s3_{size}_{width}_{phase}"
                    metrics[case + "_nanos"] = 100
                    metrics[case + "_shard_reads"] = width
                    metrics[case + "_shard_gets"] = width if phase == "cold" or size == "off" else repeat
        for callers in (1, 2, 4, 5):
            case = f"s3_shared_{callers}"
            metrics[case + "_nanos"] = 100
            metrics[case + "_shard_reads"] = callers
            metrics[case + "_shard_gets"] = 1
        for case in ("s3_uneven", "s3_slow_first", "s3_slow_last"):
            metrics[case + "_nanos"] = 100
            metrics[case + "_shard_reads"] = 8
            metrics[case + "_shard_gets"] = 8
        suite.validate_checkpoint_s3(metrics)
        for field in metrics:
            broken = metrics.copy()
            del broken[field]
            with self.subTest(missing=field), self.assertRaises(suite.common.BenchmarkError):
                suite.validate_checkpoint_s3(broken)
        for field, value in (("s3_shared_5_shard_gets", 5), ("s3_shared_2_shard_reads", 1),
                             ("s3_half_8_repeat_shard_gets", 8), ("s3_short_8_repeat_shard_gets", 8),
                             ("s3_full_8_repeat_shard_gets", 8), ("s3_short_8_cold_shard_gets", 2),
                             ("s3_off_5_cold_shard_reads", 2), ("s3_uneven_shard_reads", 9),
                             ("s3_slow_first_shard_gets", 7), ("s3_slow_last_shard_reads", 0)):
            with self.subTest(field=field), self.assertRaises(suite.common.BenchmarkError):
                suite.validate_checkpoint_s3(metrics | {field: value})

    def test_isolated_probes_require_exact_reads(self):
        for kind, count, reads in (("sparse", 2047, 2), ("dense", 2048, 1)):
            probe = "s3wal-collection-" + kind
            prefix = f"retain_{count}_"
            metrics = {"collection_validated": 1, prefix + "nanos": 1,
                       prefix + "shard_reads": reads, prefix + "shard_gets": 0}
            suite.validate_isolated(metrics, probe)
            for field, value in (("shard_reads", 0), ("shard_reads", 3), ("shard_gets", 1)):
                with self.assertRaises(suite.common.BenchmarkError):
                    suite.validate_isolated(metrics | {prefix + field: value}, probe)

        probe = "s3wal-publication-isolated"
        prefix = "s3wal_b512_warm_"
        metrics = dict(validated=1, checkpoint_shards=1, checkpoint_blocks=1, checkpoint_commits=0)
        for part, reads in (("before", 0), ("after", 1)):
            metrics.update({part + "_" + key: value for key, value in
                            dict(nanos=1, shard_reads=reads, shard_gets=0, shard_puts=0).items()})
            for phase in ("coordination_wait", "snapshot", "validation", "payload_prepare", "state_commit", "payload_finish"):
                metrics[f"{part}_phase_{phase}_nanos"] = 1
        metrics = {prefix + key: value for key, value in metrics.items()}
        suite.validate_isolated(metrics, probe)
        for field, value in (("before_shard_reads", 1), ("after_shard_reads", 0), ("after_shard_reads", 2),
                             ("after_shard_gets", 1), ("before_shard_puts", 1)):
            with self.assertRaises(suite.common.BenchmarkError):
                suite.validate_isolated(metrics | {prefix + field: value}, probe)
        del metrics[prefix + "before_phase_snapshot_nanos"]
        with self.assertRaises(suite.common.BenchmarkError):
            suite.validate_isolated(metrics, probe)

    def test_rooting_requires_every_selected_case(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            output = root / "report.json"
            arguments = ["--probe", "rooting-verification", "--blobs", "4096",
                         "--repetitions", "1", "--output", str(output), "--probe-binary"]
            s3wal = dict(nanos=9, shard_reads=3, shard_gets=0, shard_get_bytes=0, shard_puts=0, validated=1,
                        checkpoint_commits=0, checkpoint_shards=1, checkpoint_blocks=17)

            def fields(case):
                if case.startswith("rooting_sqlite_"):
                    return dict(nanos=9, validated=1)
                fields = dict(s3wal)
                if "_nested_" in case:
                    del fields["nanos"]
                    records, links = suite.ROOTING_PEAK_LIMITS[case]
                    fields.update(peak_records=records, peak_links=links)
                if "_reopened_" in case:
                    fields.update(shard_gets=1, shard_get_bytes=4096)
                if "_c131072" in case:
                    fields.update(checkpoint_shards=2, checkpoint_blocks=257)
                if case in suite.ROOTING_READS:
                    fields["shard_reads"], fields["shard_gets"] = suite.ROOTING_READS[case]
                return fields

            def metrics_for(groups):
                return " ".join(f"{case}_{field} {value}" for group in groups for case in suite.rooting_cases(group)
                                for field, value in fields(case).items())

            cases = [case for group in suite.ROOTING_GROUPS for case in suite.rooting_cases(group)]
            self.assertEqual(len(cases), len(set(cases)))
            self.assertEqual(len(cases), 96)
            self.assertIn("rooting_s3wal_warm_r4_shared_l64_unwitnessed_c8192_spill32", cases)
            self.assertIn("rooting_s3wal_warm_r65_common63_l64_unwitnessed_c4160", cases)
            self.assertEqual(set(suite.ROOTING_READS), {c for c in cases if not c.startswith("rooting_sqlite_")})
            self.assertEqual(set(suite.ROOTING_PEAK_LIMITS), {c for c in cases if "_nested_" in c})
            self.assertIn("rooting_s3wal_warm_r1_nested_independent_l128_unwitnessed_c16384_spill1024", cases)
            self.assertIn("rooting_sqlite_r128_common32_l64_unwitnessed_c8192", cases)
            self.assertIn("rooting_s3wal_warm_r64_sliding_l64_unwitnessed_c4096", cases)
            self.assertIn("rooting_s3wal_warm_r1_nested_l256_unwitnessed_c4_spill1279", cases)
            self.assertIn("rooting_s3wal_warm_r257_shared_l1_unwitnessed_c8192", cases)
            self.assertIn("rooting_s3wal_warm_r512_independent_l64_unwitnessed_c32768", cases)
            self.assertIn("rooting_s3wal_reopened_r512_independent_l1_unwitnessed_c131072", cases)
            self.assertIn("rooting_s3wal_warm_r1_independent_l513_unwitnessed_c8192", cases)
            self.assertIn("rooting_s3wal_warm_r1_independent_l4097_unwitnessed_c8192", cases)
            self.assertIn("rooting_s3wal_warm_r2_independent_l2049_unwitnessed_c8192", cases)
            self.assertIn("rooting_s3wal_warm_r512_independent_l1_unwitnessed_c8192_spill1025", cases)
            self.assertIn("rooting_s3wal_warm_r512_independent_l1_unwitnessed_c8192_traversal1023", cases)
            self.assertIn("rooting_sqlite_r512_independent_l64_unwitnessed_c32768", cases)
            complete = metrics_for(suite.ROOTING_GROUPS)
            for broken in ("rooting_s3wal_warm_r1_nested_l4097_unwitnessed_c4_peak_links 20489",
                           "rooting_sqlite_r64_common1_l64_unwitnessed_c4096_nanos 9",
                           "rooting_s3wal_warm_r513_shared_l1_unwitnessed_c8192_validated 1",
                           "rooting_s3wal_warm_r1_independent_l1_witnessed_c8192_nanos 9",
                           "rooting_s3wal_warm_r256_shared_l64_unwitnessed_c16384_shard_reads 3",
                           "rooting_s3wal_warm_r512_independent_l1_unwitnessed_c8192_spill64_checkpoint_shards 1",
                           "rooting_sqlite_r512_independent_l1_unwitnessed_c8192_validated 1"):
                binary = fake_probe(root, complete.replace(broken, ""))
                with self.assertRaisesRegex(suite.common.BenchmarkError, "missing or invalid rooting case"):
                    suite.main(arguments + [str(binary)])
                self.assertFalse(output.exists())
            for field, value in (("r6_nested_l2048_unwitnessed_c4_peak_records 12290", "12291"),
                                 ("r1_nested_l256_unwitnessed_c4_peak_links 1280", "1281"),
                                 ("r1_nested_l256_unwitnessed_c4_spill1279_shard_gets 0", "1"),
                                 ("rooting_s3wal_warm_r512_independent_l1_unwitnessed_c8192_traversal1023_shard_reads 9", "0"),
                                 ("rooting_s3wal_warm_r512_shared_l64_unwitnessed_c32768_shard_reads 5", "0"),
                                 ("rooting_s3wal_reopened_r512_independent_l1_unwitnessed_c8192_shard_gets 1", "0"),
                                 ("rooting_s3wal_warm_r512_independent_l1_unwitnessed_c131072_checkpoint_shards 2", "1"),
                                 ("rooting_s3wal_warm_r255_independent_l1_unwitnessed_c8192_shard_puts 0", "1")):
                binary = fake_probe(root, complete.replace(field, field.rsplit(" ", 1)[0] + " " + value))
                with self.assertRaisesRegex(suite.common.BenchmarkError, "missing or invalid rooting case"):
                    suite.main(arguments + [str(binary)])
                self.assertFalse(output.exists())
            for field, value in (("r1_nested_l256_unwitnessed_c4_spill1280_shard_reads 4", "8"),
                                 ("r64_common63_l64_unwitnessed_c4096_shard_reads 3", "10"),
                                 ("r128_common32_l64_unwitnessed_c8192_shard_reads 11", "14"),
                                 ("r512_independent_l1_unwitnessed_c8192_shard_reads 5", "3080"),
                                 ("r513_independent_l1_unwitnessed_c8192_shard_reads 8", "15"),
                                 ("r512_independent_l1_unwitnessed_c131072_shard_gets 8", "1")):
                binary = fake_probe(root, complete.replace(field, field.rsplit(" ", 1)[0] + " " + value))
                with self.assertRaisesRegex(suite.common.BenchmarkError, "s3wal reads"):
                    suite.main(arguments + [str(binary)])
            binary = fake_probe(root, complete, groups=",".join(suite.ROOTING_GROUPS))
            self.assertEqual(suite.main(arguments + [str(binary)]), 0)
            report = json.loads(output.read_text())
            self.assertEqual(report["configuration"]["rooting_groups"], list(suite.ROOTING_GROUPS))

            binary = fake_probe(root, metrics_for(["spill", "sqlite"]), groups="spill,sqlite")
            self.assertEqual(suite.main(["--rooting-groups", "spill,sqlite", *arguments, str(binary)]), 0)
            for invalid in ("", "counts,counts", "everything"):
                with self.subTest(invalid=invalid), mock.patch("sys.stderr", io.StringIO()):
                    with self.assertRaises(SystemExit):
                        suite.main(["--rooting-groups", invalid, *arguments, str(binary)])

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
                                 rooting_nanos=6, rooting_shard_puts=0, rooting_shard_reads=5, rooting_shard_gets=0)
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
                               dict(s3wal_c512_warm_rooting_shard_reads=3080),
                               dict(s3wal_c512_reopened_rooting_shard_reads=3080),
                               dict(s3wal_c512_reopened_rooting_shard_gets=1),
                               dict(s3wal_c8080_warm_after_shard_puts=1)):
                with self.subTest(regression), self.assertRaises(suite.common.BenchmarkError):
                    suite.validate_checkpoint_publication(metrics | regression, corpora)

            complete = probe_output(metrics)
            for missing in ("s3wal_b513_reopened_validated 1", "s3wal_b511_warm_before_nanos 7",
                            "s3wal_c512_reopened_checkpoint_blocks 2", "s3wal_c8080_warm_after_shard_puts 0",
                            "s3wal_c8081_warm_checkpoint_commits 0", "s3wal_c131072_reopened_after_nanos 9",
                            "s3wal_c8192_warm_checkpoint_shards 1", "s3wal_b512_warm_after_shard_gets 0",
                            "s3wal_c512_reopened_rooting_shard_reads 5",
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
                for iteration in range(2):
                    for projection in ("bits", "checked"):
                        case = f"projection_{links}_{iteration}_{projection}"
                        metrics += (f" {case}_nanos 9 {case}_shard_reads 1 {case}_shard_gets 0"
                                    f" {case}_peak_records 0 {case}_peak_links 0")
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
                           1024: (8, 8, 7, 384), 1025: (9, 9, 7, 384)}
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
                               dict(compare_interleaved_4_shards_1024_parents_shard_gets=8),
                               dict(compare_interleaved_4_shards_1025_parents_shard_gets=9),
                               dict(walk_interleaved_4_shards_512_parents_peak_records=512,
                                    walk_interleaved_4_shards_512_parents_peak_links=32768),
                               dict(walk_64_links_16_mib_peak_records=512, walk_64_links_16_mib_peak_links=32768),
                               dict(retain_64_links_16_mib_peak_records=960, retain_64_links_16_mib_peak_links=61440),
                               dict(retain_1_links_8_mib_shard_reads=17),
                               dict(replay_513_links_64_peak_records=1, replay_513_links_64_peak_links=64),
                               dict(replay_513_links_64_shard_reads=3)):
                with self.subTest(regression), self.assertRaisesRegex(suite.common.BenchmarkError, "s3wal"):
                    suite.validate_checkpoint_memory(valid | regression)
            for missing in ("projection_64_1_checked_nanos 9", "memory_validated 1", "largest_shard_bytes 9000000", "parent_bytes 70000000",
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
            cases.update({f"witness_interleaved_{count}": reads
                          for count, reads in ((511, 2), (512, 2), (513, 3), (1023, 2), (1024, 2),
                                               (1025, 4), (4095, 8), (4096, 8), (4097, 9))})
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
