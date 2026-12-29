import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from benchmarks import all as runner
from benchmarks.suites import bulk_closure as bulk
from benchmarks.suites.repository import BenchmarkError


class BulkClosureTests(unittest.TestCase):
    def test_index_shards_cover_concurrency_and_repeated_directories(self):
        for profile in ("smoke", "standard"):
            args = bulk.build_parser().parse_args(["--output", "results.json", "--profile", profile])
            cases = set(bulk.matrix(args))
            for name, (files, _) in bulk.SHARDS.items():
                enabled = profile == "standard" or name in (
                    "shards-16-16", "shards-17-16", "shards-32-1", "shards-64-32-4096",
                    "shards-127-127", "shards-128-128", "shards-129-129")
                self.assertEqual(("local", name, files) in cases, enabled and os.name == "posix")
                self.assertNotIn(("memory", name, files), cases)
        for files in (3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33, 127, 128, 129, 255, 256, 257, 512):
            for shards in (1, min(256, files)):
                self.assertIn(f"shards-{files}-{shards}", bulk.SHARDS)
        for length in (4095, 4096, 4097, 9232):
            self.assertEqual(bulk.SHARD_LENGTHS[f"shards-64-32-{length}"], length)

    def test_index_shards_require_all_file_and_directory_syncs(self):
        def parse(dirs, files=32, baseline=False, **overrides):
            metrics = dict(wall_ns=1, bao_index_put_calls=files, catalog_file_sync_calls=files,
                           bao_shard_file_sync_calls=files, bao_index_ancestors_calls=1,
                           bao_shard_write_bytes=files * 1024,
                           bao_shard_directory_sync_calls=dirs, catalog_directory_sync_calls=dirs + 3)
            metrics.update(overrides)
            return bulk.parse("bulk " + json.dumps(metrics) + "\ntest result: ok. 1 passed;",
                              f"shards-{files}-{min(16, files - 1)}", files, baseline=baseline)

        parse(32, baseline=True)
        parse(16)
        parse(16, files=16)
        parse(16, files=17)
        with self.assertRaises(BenchmarkError):
            parse(15, files=16)
        with self.assertRaises(BenchmarkError):
            parse(17, files=17)
        for dirs in (15, 17, 32, 33):
            with self.assertRaises(BenchmarkError):
                parse(dirs)
        for key in ("bao_index_put_calls", "catalog_file_sync_calls", "bao_shard_file_sync_calls",
                    "bao_index_ancestors_calls", "catalog_directory_sync_calls", "bao_shard_write_bytes"):
            with self.assertRaises(BenchmarkError):
                parse(16, **{key: 0})

    @unittest.skipUnless(os.name == "posix", "shard probes require Unix")
    def test_prebuilt_candidate_requires_grouped_directory_syncs(self):
        # A legacy probe syncs each file's parent, even for one shared shard.
        def legacy_probe(command, stdout, stderr):
            metrics = dict(wall_ns=1, bao_index_put_calls=32, catalog_file_sync_calls=32,
                           bao_shard_file_sync_calls=32, bao_index_ancestors_calls=1,
                           bao_shard_write_bytes=32 * 1024, bao_shard_directory_sync_calls=32,
                           catalog_directory_sync_calls=35)
            stdout.write_text("bulk " + json.dumps(metrics) + "\ntest result: ok. 1 passed;")
            return {}

        with (tempfile.TemporaryDirectory() as directory,
              mock.patch.object(bulk.common, "environment_metadata", return_value={}),
              mock.patch.object(bulk.common, "measured_command", side_effect=legacy_probe) as probe):
            args = ["--probe-binary", __file__, "--case", "shards-32-1",
                    "--output", str(Path(directory) / "results.json")]
            with self.assertRaisesRegex(BenchmarkError, "unexpected shard durability"):
                bulk.main(args)
            probe.reset_mock()
            with self.assertRaisesRegex(BenchmarkError, "unexpected shard durability"):
                bulk.main([*args, "--baseline-binary", __file__])
            # The first repetition accepts the legacy baseline, then rejects the candidate.
            self.assertEqual(probe.call_count, 2)

    def test_file_worker_control_requires_the_chosen_limit_and_complete_io(self):
        metrics = dict(bao_shard_workers_8_calls=1, bao_index_put_calls=17, bao_shard_write_bytes=17000,
                       bao_shard_create_calls=17, bao_shard_write_calls=17, bao_shard_rename_calls=17,
                       bao_shard_file_sync_calls=17)
        case = "bao-files-129"
        self.assertTrue(bulk.file_worker_case("local", case))
        self.assertFalse(bulk.file_worker_case("memory", case))
        self.assertFalse(bulk.file_worker_case("local", "bao-files-128"))
        self.assertEqual(bulk.file_work(metrics, case, 8)["bao_shard_write_bytes"], 17000)
        for limit in (None, 4, 32):
            with self.assertRaises(BenchmarkError):
                bulk.file_work(metrics, case, limit)
        for key in metrics:
            with self.assertRaises(BenchmarkError):
                bulk.file_work({**metrics, key: 0}, case, 8)

    def test_writer_cases_share_the_local_backend_and_cross_the_batch_boundary(self):
        for profile in ("smoke", "standard"):
            args = bulk.build_parser().parse_args(["--output", "results.json", "--profile", profile])
            matrix = set(bulk.matrix(args))
            for case, (writers, shape) in bulk.WRITERS.items():
                roots = writers * (bulk.LOCAL[shape] if shape in bulk.SHARDS else bulk.SPECIAL[shape])
                enabled = profile == "standard" or case in ("writers-2-shards-128-128",
                                                             "writers-1-shards-128-128-nofile-32")
                if case in bulk.NOFILE:
                    enabled = enabled and bulk.nofile_supported(bulk.NOFILE[case])
                self.assertEqual(("local", case, roots) in matrix, enabled and os.name == "posix")
                self.assertNotIn(("memory", case, roots), matrix)
                self.assertEqual(bulk.file_worker_case("local", case), case not in bulk.NOFILE)
        for writers in (1, 2, 4, 8):
            for files in (127, 128, 129):
                self.assertIn(f"writers-{writers}-shards-{files}-{files}", bulk.WRITERS)
        for writers in (1, 2, 4):
            self.assertIn(f"writers-{writers}-compact-4096-64-8", bulk.WRITERS)

    def test_constrained_writers_check_observed_limits_and_fallback(self):
        for limit in (63, 64, 65):
            case = f"writers-1-shards-128-128-nofile-{limit}"
            self.assertEqual(bulk.NOFILE[case], limit)
            metrics = dict(writer_0_ns=1, wall_ns=2, bao_index_put_calls=128,
                           bao_shard_file_sync_calls=128, bao_index_ancestors_calls=1,
                           fd_initial=9, fd_peak_sampled=25, bao_shard_workers_16_calls=1)
            bulk.check_writers(metrics, case, 1)
            with self.assertRaises(BenchmarkError):
                bulk.check_writers({**metrics, "fd_peak_sampled": limit + 1}, case, 1)
            metrics["bao_shard_workers_32_calls"] = metrics.pop("bao_shard_workers_16_calls")
            if limit == 63:
                with self.assertRaises(BenchmarkError):
                    bulk.check_writers(metrics, case, 1)
            else:
                bulk.check_writers(metrics, case, 1)

    def test_writer_cases_require_every_completion_and_every_barrier(self):
        case = "writers-2-shards-128-128"
        metrics = dict(wall_ns=10, writer_0_ns=7, writer_1_ns=9, bao_index_put_calls=256,
                       bao_shard_workers_16_calls=2, bao_shard_create_calls=256, bao_shard_write_calls=256,
                       bao_shard_rename_calls=256, bao_shard_write_bytes=256 * 1024,
                       bao_shard_file_sync_calls=256, catalog_file_sync_calls=256, bao_index_ancestors_calls=2,
                       bao_shard_directory_sync_calls=256, catalog_directory_sync_calls=262)

        def parse(**changes):
            output = "bulk " + json.dumps({**metrics, **changes}) + "\ntest result: ok. 1 passed;"
            return bulk.parse(output, case, 256, baseline=True)

        bulk.file_work(parse(), case, 16)
        parse(fd_initial=10, fd_peak_sampled=10)
        for change in (dict(writer_1_ns=0), dict(writer_0_ns=11), dict(writer_2_ns=5),
                       dict(fd_initial=10), dict(fd_peak_sampled=12), dict(fd_initial=12, fd_peak_sampled=9),
                       dict(bao_shard_file_sync_calls=255), dict(bao_shard_workers_16_calls=1),
                       dict(bao_shard_directory_sync_calls=128), dict(bao_shard_write_bytes=128 * 1024),
                       dict(bao_index_ancestors_calls=1), dict(catalog_directory_sync_calls=259)):
            with self.assertRaises(BenchmarkError):
                parse(**change)

    def test_concurrent_compactions_count_each_input_pack(self):
        case = "writers-2-compact-4096-64-8"
        metrics = dict(wall_ns=10, writer_0_ns=7, writer_1_ns=9, bao_index_put_calls=530,
                       bao_shard_file_sync_calls=530, bao_index_ancestors_calls=2, bao_shard_workers_32_calls=2,
                       bao_compact_calls=2, sidecar_prepare_calls=2, bao_index_read_calls=6,
                       bao_index_read_bytes=3000, bao_pack_read_calls=128, bao_pack_read_bytes=1676 * 128,
                       bao_pack_put_calls=2)

        def parse(**changes):
            output = "bulk " + json.dumps({**metrics, **changes}) + "\ntest result: ok. 1 passed;"
            return bulk.parse(output, case, 1024)

        parse()
        for change in (dict(bao_pack_read_calls=64), dict(bao_pack_put_calls=1), dict(bao_compact_calls=1),
                       dict(bao_shard_file_sync_calls=529), dict(sidecar_prepare_calls=1)):
            with self.assertRaises(BenchmarkError):
                parse(**change)

    def test_matrix(self):
        args = bulk.build_parser().parse_args(["--output", "results.json"])
        cases = set(bulk.matrix(args))
        for backend in ("memory", "local"):
            for name in bulk.SHAPES:
                for size in (1, 15, 16, 17, 32, 128, 255, 256, 257, 400, 511, 512, 513, 528):
                    self.assertIn((backend, name, size), cases)
            for name, count in bulk.SPECIAL.items():
                self.assertIn((backend, name, count), cases)
            for width in (284, 285):
                self.assertIn((backend, f"shared-fanout-{width}", 2), cases)

    def test_compaction_cases_cover_pack_occupancy_and_index_split(self):
        for profile in ("smoke", "standard"):
            args = bulk.build_parser().parse_args(["--output", "results.json", "--profile", profile])
            cases = set(bulk.matrix(args))
            for backend in ("memory", "local"):
                self.assertIn((backend, "compact-129-2-8", 16), cases)
                for total in (127, 130):
                    self.assertEqual((backend, f"compact-{total}-1-8", 8) in cases, profile == "standard")
                for total, packs in ((128, 1), (129, 1), (4096, 1), (4096, 2), (4096, 64), (4096, 256)):
                    for remove in (7, 8, 9):
                        case = f"compact-{total}-{packs}-{remove}"
                        self.assertEqual((backend, case, packs * remove) in cases,
                                         profile == "standard" or (total == 129 and remove <= 8)
                                         or (total == 128 and remove == 8))
                for remove in (1, 16):
                    self.assertEqual((backend, f"compact-4096-1-{remove}", remove) in cases,
                                     profile == "standard")
                for packs in (89, 90, 91):
                    self.assertEqual((backend, f"compact-4096-{packs}-9", packs * 9) in cases,
                                     profile == "standard")

    def test_inventory_control_runs_in_both_profiles(self):
        for profile in ("smoke", "standard"):
            args = runner.suite_arguments("bulk-closure", Path("bin"), profile, 1)
            parsed = bulk.build_parser().parse_args([*args, "--output", "results.json"])
            self.assertTrue(parsed.compare_serial_inventory)
            limits = [16] if profile == "smoke" else [1, 4, 8, 16, 32]
            self.assertEqual(parsed.compare_file_workers, limits if os.name == "posix" else [])
            self.assertEqual(parsed.profile, profile)

    def test_inventory_control_requires_one_scan_with_the_requested_limit(self):
        metrics = dict(bao_inventory_calls=1, bao_inventory_limit_calls=1,
                       bao_inventory_limit_items=16, bao_index_read_calls=35,
                       bao_index_read_bytes=21536, bao_index_put_calls=11,
                       bao_pack_read_calls=1, bao_pack_read_bytes=1676, bao_pack_put_calls=1)
        expected = bulk.inventory_work(metrics, "candidate")
        for key in ("bao_inventory_calls", "bao_inventory_limit_calls", "bao_inventory_limit_items"):
            with self.assertRaises(BenchmarkError):
                bulk.inventory_work({**metrics, key: 0}, "candidate")
        with self.assertRaises(BenchmarkError):
            bulk.inventory_work(metrics, "serial")
        metrics["bao_inventory_limit_items"] = 1
        self.assertEqual(expected, bulk.inventory_work(metrics, "serial"))
        for key in ("bao_index_read_calls", "bao_index_read_bytes", "bao_index_put_calls",
                    "bao_pack_read_calls", "bao_pack_read_bytes", "bao_pack_put_calls"):
            self.assertNotEqual(expected, bulk.inventory_work({**metrics, key: 0}, "serial"))

    def test_compaction_checks_physical_pack_reads_and_rewrites(self):
        def parse(case, size, reads, writes, **overrides):
            metrics = dict(wall_ns=10, bao_compact_calls=1, sidecar_prepare_calls=1,
                           bao_index_read_calls=2, bao_index_read_bytes=100, bao_index_put_calls=1,
                           bao_pack_read_calls=reads, bao_pack_read_bytes=1676 * reads,
                           bao_pack_put_calls=writes)
            metrics.update(overrides)
            line = "bulk " + json.dumps(metrics) + "\ntest result: ok. 1 passed; 0 failed"
            bulk.parse(line, case, size)

        parse("compact-128-1-7", 7, 1, 0)
        parse("compact-129-1-8", 8, 1, 1)
        parse("compact-4096-64-9", 576, 64, 64)
        parse("compact-4096-1-16", 16, 0, 0)
        for packs, writes in ((2, 1), (89, 1), (90, 1), (91, 2), (256, 3)):
            parse(f"compact-4096-{packs}-9", packs * 9, packs, writes)
            with self.assertRaises(BenchmarkError):
                parse(f"compact-4096-{packs}-9", packs * 9, packs, writes - 1)
        for key in ("bao_index_read_bytes", "bao_index_read_calls", "bao_index_put_calls",
                    "bao_compact_calls", "sidecar_prepare_calls", "bao_pack_read_bytes",
                    "bao_pack_read_calls", "bao_pack_put_calls"):
            with self.assertRaises(BenchmarkError):
                parse("compact-129-1-8", 8, 1, 1, **{key: 0})
        with self.assertRaises(BenchmarkError):
            parse("compact-128-1-7", 7, 1, 1)

    def test_outboard_cases_cross_the_first_block(self):
        for width, length, other in ((284, 16370, 285), (285, 16428, 284)):
            metrics = dict(verify_calls=1, wall_ns=10, witness_items=2, format_calls=2,
                           payload_bytes=2 * length)
            line = "bulk " + json.dumps(metrics) + "\ntest result: ok. 1 passed; 0 failed"
            bulk.parse(line, f"shared-fanout-{width}", 2)
            with self.assertRaises(BenchmarkError):
                bulk.parse(line, f"shared-fanout-{other}", 2)

    def test_bao_cases_cover_block_and_index_boundaries_on_local_storage(self):
        for profile in ("smoke", "standard"):
            args = bulk.build_parser().parse_args(["--output", "results.json", "--profile", profile])
            cases = set(bulk.matrix(args))
            for name in ("cold-16384", "cold-16385", "populated-16384", "populated-16385",
                         "files-127", "files-128", "files-129", "warm-128", "warm-129",
                         "nodes-3", "nodes-15", "nodes-16"):
                self.assertEqual(("local", f"bao-{name}", 1) in cases,
                                 profile == "standard" or name.startswith("cold-")
                                 or name in ("nodes-16", "files-129"))
                self.assertNotIn(("memory", f"bao-{name}", 1), cases)

    def test_bao_edits_read_existing_index_and_write_only_affected_nodes(self):
        edits = {f"bao-{state}-{n}": writes for state in ("edit", "edit-warm")
                 for n, writes in ((127, 1), (128, 17), (129, 2))}
        edits.update({f"bao-replace-{n}": writes for n, writes in
                      ((2, 3), (15, 12), (16, 12), (17, 12), (32, 17), (128, 17))})
        for profile in ("smoke", "standard"):
            args = bulk.build_parser().parse_args(["--output", "results.json", "--profile", profile])
            cases = set(bulk.matrix(args))
            for case in edits:
                self.assertEqual(("local", case, 1) in cases,
                                 profile == "standard" or case in ("bao-edit-129", "bao-replace-16"))
                self.assertNotIn(("memory", case, 1), cases)

        def parse(case, **overrides):
            length = {127: 7264, 128: 7322}.get(int(case.split("-")[-1]), 7380)
            metrics = dict(verify_calls=1, wall_ns=10, witness_items=1, state_commit_calls=1,
                           chunk_pack_put_calls=1, format_calls=1, bao_pack_put_calls=1,
                           payload_bytes=7380 if case.startswith("bao-replace-") else length,
                           bao_index_read_calls=2, bao_index_read_bytes=1088, bao_index_put_calls=edits[case])
            metrics.update(overrides)
            line = "bulk " + json.dumps(metrics) + "\ntest result: ok. 1 passed; 0 failed"
            bulk.parse(line, case, 1)

        for case in edits:
            parse(case)
            for key in ("bao_index_read_calls", "bao_index_read_bytes", "payload_bytes", "bao_index_put_calls"):
                with self.assertRaises(BenchmarkError):
                    parse(case, **{key: 0})

    def test_bao_publication_requires_a_pack_and_the_expected_index_shape(self):
        def parse(case, **overrides):
            metrics = dict(verify_calls=1, wall_ns=10, witness_items=1, state_commit_calls=1,
                           chunk_pack_put_calls=1, format_calls=1, payload_bytes=64)
            metrics.update(overrides)
            line = "bulk " + json.dumps(metrics) + "\ntest result: ok. 1 passed; 0 failed"
            bulk.parse(line, case, 1)

        one = dict(bao_pack_put_calls=1, bao_index_put_calls=1)
        parse("bao-cold-16384")
        parse("bao-populated-16385", **one)
        parse("bao-files-128", **one)
        for case, writes in (("bao-nodes-3", 3), ("bao-nodes-15", 15), ("bao-nodes-16", 16),
                             ("bao-files-129", 17), ("bao-warm-128", 1), ("bao-warm-129", 17)):
            parse(case, bao_pack_put_calls=1, bao_index_put_calls=writes)
            with self.assertRaises(BenchmarkError):
                parse(case, bao_pack_put_calls=1, bao_index_put_calls=writes - 1)
            if writes > 1:
                commits = (writes + 15) // 16
                parse(case, bao_pack_put_calls=1, bao_index_prepare_calls=writes, bao_index_commit_calls=commits)
                with self.assertRaises(BenchmarkError):
                    parse(case, bao_pack_put_calls=1, bao_index_prepare_calls=writes, bao_index_commit_calls=commits - 1)
        for case in ("bao-cold-16384", "bao-files-129"):
            with self.assertRaises(BenchmarkError):
                parse(case, **one)
        for key in ("chunk_pack_put_calls", "bao_pack_put_calls", "bao_index_put_calls",
                    "state_commit_calls", "witness_items"):
            with self.assertRaises(BenchmarkError):
                parse("bao-cold-16385", **dict(one, **{key: 0}))

    def test_durable_cases_are_local_and_cover_first_and_repeated_commits(self):
        for profile in ("smoke", "standard"):
            args = bulk.build_parser().parse_args(["--output", "results.json", "--profile", profile])
            cases = set(bulk.matrix(args))
            for n in (1, 2, 16):
                self.assertEqual(("local", f"durable-{n}", n) in cases, n <= 2 or profile == "standard")
                self.assertNotIn(("memory", f"durable-{n}", n), cases)
                self.assertEqual(("local", f"durable-warm-{n}", n) in cases, n == 2 or profile == "standard")
                self.assertNotIn(("memory", f"durable-warm-{n}", n), cases)
        args.case = ["durable-2"]
        self.assertEqual(list(bulk.matrix(args)), [("local", "durable-2", 2)])

    def test_durable_checks_require_every_commit_and_its_catalog(self):
        metrics = dict(verify_calls=2, wall_ns=10, witness_items=2, state_commit_calls=2,
                       catalog_root_calls=2, pack_flush_calls=2, catalog_file_sync_calls=3,
                       format_calls=2, payload_bytes=1000)

        def output(data):
            return "bulk " + json.dumps(data) + "\ntest result: ok. 1 passed; 0 failed"

        bulk.parse(output(metrics), "durable-2", 2)
        bulk.check_link_control(dict(catalog_marker_calls=1), "candidate", "durable-2", True)
        for calls in (0, 2):
            with self.assertRaises(BenchmarkError):
                bulk.check_link_control(dict(catalog_marker_calls=calls), "candidate", "durable-2", True)
        for key in ("state_commit_calls", "catalog_root_calls", "pack_flush_calls",
                    "catalog_file_sync_calls", "witness_items"):
            with self.assertRaises(BenchmarkError):
                bulk.parse(output(dict(metrics, **{key: 0})), "durable-2", 2)

    def test_partial_and_complete_pages(self):
        args = bulk.build_parser().parse_args(["--output", "results.json", "--profile", "smoke"])
        cases = set(bulk.matrix(args))
        for width in [254, 255]:
            self.assertIn(("local", f"shared-fanout-{width}", 2), cases)
        data = {"validated_items": 2, "records_items": 254}
        bulk.check_link_control(data, "points", "shared-fanout-254", True)
        bulk.check_link_control(dict(data, records_items=260), "candidate", "shared-fanout-255", True)
        bulk.check_link_control(dict(data, point_calls=2, records_items=258), "points", "shared-fanout-255", False)
        bulk.check_link_control(dict(data, point_calls=2, records_items=1806), "candidate", "shared-fanout-513", True)
        with self.assertRaises(BenchmarkError):
            bulk.check_link_control(dict(data, records_items=260), "points", "shared-fanout-255", True)
        with self.assertRaises(BenchmarkError):
            bulk.check_link_control(dict(data, point_calls=2), "candidate", "shared-fanout-255", True)
        with self.assertRaises(BenchmarkError):
            bulk.check_link_control(dict(data, records_items=1784), "candidate", "shared-fanout-255", True)
        with self.assertRaises(BenchmarkError):
            bulk.check_link_control({"reachable_calls": 2}, "candidate", bulk.SHAPES[0], False)

    def test_short_or_duplicated_run_fails(self):
        metrics = dict(verify_calls=2, wall_ns=10, witness_items=528, validated_calls=3, records_calls=2,
                       format_calls=528, payload_bytes=1000)
        line = "bulk " + json.dumps(metrics) + "\n"
        passed = "test result: ok. 1 passed; 0 failed"
        self.assertEqual(bulk.parse(line + passed, bulk.SHAPES[0], 528)["metadata_calls"], 5)
        for out in (line, passed, line * 2 + passed, line.replace('"format_calls": 528', '"format_calls": 527') + passed):
            with self.assertRaises(BenchmarkError):
                bulk.parse(out, bulk.SHAPES[0], 528)
        with self.assertRaises(BenchmarkError):
            bulk.parse(line + passed, "project16", 409)

    def test_revision_retry_reuses_proofs_and_resubmits_each_witness(self):
        metrics = dict(verify_calls=4, wall_ns=10, mutation_calls=5, witness_items=640,
                       format_calls=512, payload_bytes=32840)
        line = "bulk " + json.dumps(metrics) + "\ntest result: ok. 1 passed; 0 failed"
        self.assertEqual(bulk.parse(line, "concurrent", 128)["retries"], 1)
        with self.assertRaises(BenchmarkError):
            bulk.parse(line.replace("640", "639"), "concurrent", 128)
