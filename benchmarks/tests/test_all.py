import importlib
import json
import pathlib
import subprocess
import sys
import tempfile
import unittest
import tomllib
from unittest import mock
from benchmarks import all as runner
from benchmarks import cli

class AllSuiteTests(unittest.TestCase):
    def test_pressure_suites_share_the_library_probe_in_all(self):
        probes = ["root-eviction", "build-cache-batches", "build-cache-retention", "build-cache-vacuum"]
        commands = runner.build_commands(probes, pathlib.Path("/build"))
        self.assertEqual(len(commands), 1)
        self.assertIn("--lib", commands[0])
        for probe in probes:
            args = runner.suite_arguments(probe, pathlib.Path("/binaries"), "smoke", 1)
            self.assertIn("/binaries/casita-lib-test", args)

    def test_s3_import_pin_smoke_covers_serial_and_parallel_ingestion(self):
        from benchmarks.suites.pack import s3_index

        entry, = [entry for entry in cli.entrypoints() if entry["id"] == "s3-pack-index"]
        sweep = entry["boundaries"]["file_concurrency"]
        self.assertTrue({15, 16, 17, 63, 64, 65}.issubset(sweep))
        args = runner.suite_arguments("s3-pack-index", pathlib.Path("/bin"), "smoke", 1)
        options = s3_index.build_parser().parse_args(args)
        self.assertEqual(options.file_concurrency, [1, 16, 32, 64])
        self.assertEqual(options.file_kib, [8, 127, 128, 129, 1024])
        self.assertEqual(options.file_kib, entry["boundaries"]["file_kib"])
        self.assertEqual(options.targets_mib, "1,16")
        self.assertEqual(s3_index.pack_gc.unique_positive_csv(options.targets_mib),
                         entry["boundaries"]["targets_mib"])
        self.assertEqual(s3_index.build_parser().parse_args([]).file_kib, [8])
        self.assertTrue(set(options.file_concurrency).issubset(sweep))
        self.assertIsNone(s3_index.build_parser().parse_args([]).file_concurrency)

    def test_s3wal_checkpoint_probe_builds_and_receives_the_library_probe(self):
        commands = runner.build_commands(["s3wal-checkpoint-memory", "s3wal-checkpoint-replay", "s3wal-checkpoint-traversal",
                                         "s3wal-publication-checkpoints"],
                                         pathlib.Path("/build"))
        self.assertEqual(len(commands), 1)
        self.assertIn("--lib", commands[0])
        for suite in ("s3wal-checkpoint-memory", "s3wal-checkpoint-replay", "s3wal-checkpoint-traversal"):
            args = runner.suite_arguments(suite, pathlib.Path("/binaries"), "smoke", 1)
            self.assertIn("/binaries/casita-lib-test", args)
        arguments = runner.suite_arguments("s3wal-publication-checkpoints", pathlib.Path("/binaries"), "smoke", 1)
        self.assertIn("/binaries/casita-lib-test", arguments)
        # Smoke covers both explicit and automatic checkpointing.
        self.assertEqual(arguments[arguments.index("--checkpoint-corpora") + 1], "512,8192")
        arguments = runner.suite_arguments("s3wal-publication-checkpoints", pathlib.Path("/binaries"), "standard", 1)
        self.assertNotIn("--checkpoint-corpora", arguments)
        entry, = [entry for entry in cli.entrypoints() if entry["id"] == "s3wal-publication-checkpoints"]
        self.assertEqual(entry["default_arguments"], ["--probe", "s3wal-publication-checkpoints"])

    def test_s3wal_checkpoint_boundaries(self):
        entries = {entry["id"]: entry for entry in cli.entrypoints()}
        publication = entries["s3wal-publication-checkpoints"]["boundaries"]
        self.assertEqual(publication["batch_sizes"], [511, 512, 513])
        self.assertEqual(publication["checkpoint_corpora"], [512, 8080, 8081, 8192, 131072])
        self.assertEqual(publication["handles"], ["warm", "reopened"])
        traversal = entries["s3wal-checkpoint-traversal"]["boundaries"]
        self.assertEqual(traversal["buffer_capacity_bytes_from_exact"], [-1, 0])
        self.assertEqual(traversal["walk_widths"], [511, 512, 513, 8192])
        self.assertEqual(traversal["retained_objects"], [1023, 1024, 1025, 2047, 2048, 2049])

    def test_git_closure_import_builds_and_receives_its_integration_probe(self):
        commands = runner.build_commands(["git-closure-import"], pathlib.Path("/build"))
        self.assertEqual(len(commands), 1)
        command = commands[0]
        self.assertIn("test", command)
        self.assertIn("--test", command)
        self.assertEqual(command[command.index("--test") + 1], "git_closure_import")
        self.assertNotIn("--example", command)
        args = runner.suite_arguments("git-closure-import", pathlib.Path("/binaries"), "smoke", 1)
        self.assertIn("/binaries/git_closure_import", args)
        self.assertIn("--no-build", args)

    def test_small_file_closure_imports_share_the_probe_with_a_fixed_workload(self):
        commands = runner.build_commands(["git-closure-import", "git-closure-import-small-files"],
                                         pathlib.Path("/build"))
        self.assertEqual(len(commands), 1)
        self.assertEqual(commands[0][commands[0].index("--test") + 1], "git_closure_import")
        args = runner.suite_arguments("git-closure-import-small-files", pathlib.Path("/binaries"), "smoke", 1)
        self.assertIn("/binaries/git_closure_import", args)
        entry, = [entry for entry in cli.entrypoints() if entry["id"] == "git-closure-import-small-files"]
        workload = entry["default_arguments"]
        self.assertEqual(workload[workload.index("--counts") + 1], "16384")
        self.assertEqual(workload[workload.index("--file-bytes") + 1], "64")

    def test_rotation_closure_imports_straddle_the_first_local_writer_rotation(self):
        from benchmarks.suites.git_closure_import import parse_args

        commands = runner.build_commands(["git-closure-import", "git-closure-import-rotation"],
                                         pathlib.Path("/build"))
        self.assertEqual(len(commands), 1)
        entry, = [entry for entry in cli.entrypoints() if entry["id"] == "git-closure-import-rotation"]
        for profile, expected in [("smoke", {32768: 0, 32769: 1}),
                                  ("standard", {32768: 0, 32769: 1, 65536: 1, 131072: 3})]:
            args = runner.suite_arguments(entry["id"], pathlib.Path("/binaries"), profile, 1)
            self.assertIn("/binaries/git_closure_import", args)
            for options in (args, ["--profile", profile]):
                parsed = parse_args([*entry["default_arguments"], *options, "--output", "result.json"])
                self.assertEqual(parsed.backend, "local")
                self.assertEqual(parsed.counts, list(expected))
                self.assertEqual(parsed.expected_rotations, expected)

    def test_link_rotation_uses_the_git_library_probe(self):
        commands = runner.build_commands(["git-closure-import-links"], pathlib.Path("/build"))
        self.assertTrue(any("--lib" in command and "--all-features" in command for command in commands))
        args = runner.suite_arguments("git-closure-import-links", pathlib.Path("/binaries"), "smoke", 1)
        self.assertIn("/binaries/casita-lib-test", args)
        self.assertIn("--no-build", args)

    def test_git_closure_audit_builds_and_receives_its_custom_format_probe(self):
        commands = runner.build_commands(["git-closure-audit"], pathlib.Path("/build"))
        self.assertEqual(len(commands), 1)
        command = commands[0]
        self.assertEqual(command[command.index("--test") + 1], "git_closure_custom_formats")
        args = runner.suite_arguments("git-closure-audit", pathlib.Path("/binaries"), "smoke", 1)
        self.assertIn("/binaries/git_closure_custom_formats", args)
        self.assertIn("--no-build", args)

    def test_verified_stream_builds_and_receives_its_registered_probe(self):
        commands = runner.build_commands(["git-verified-stream"], pathlib.Path("/build"))
        self.assertEqual(len(commands), 1)
        command = commands[0]
        self.assertEqual(command[command.index("--test") + 1], "verified_stream")
        self.assertIn("--no-default-features", command)
        self.assertEqual(command[command.index("--features") + 1], "native,git,experimental")
        self.assertIn("verified_stream", runner.integration_probe_names())
        arguments = runner.suite_arguments("git-verified-stream", pathlib.Path("/binaries"), "smoke", 1)
        self.assertIn("/binaries/verified_stream", arguments)
        self.assertIn("--no-build", arguments)

    def test_build_retains_registered_integration_probe(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            probe = root / "git_blob_file"
            probe.write_bytes(b"integration probe")

            def build(command, **kwargs):
                self.assertIn("test", command)
                self.assertEqual(command[command.index("--test") + 1], "git_blob_file")
                kwargs["stdout"].write(json.dumps({
                    "reason": "compiler-artifact",
                    "target": {"kind": ["test"], "name": "git_blob_file"},
                    "executable": str(probe),
                }) + "\n")

            with mock.patch.object(runner.subprocess, "run", side_effect=build):
                binaries = runner.build_binaries(root, root / "build", ["git-blob-file"])
            self.assertEqual((binaries / "git_blob_file").read_bytes(), b"integration probe")
            artifacts = json.loads((root / "artifacts.json").read_text())
            self.assertEqual(artifacts["git_blob_file"]["sha256"], runner.fingerprint(probe))

    def test_git_blob_file_builds_and_receives_its_integration_probe(self):
        commands = runner.build_commands(["git-blob-file"], pathlib.Path("/build"))
        self.assertEqual(len(commands), 1)
        command = commands[0]
        self.assertIn("test", command)
        self.assertEqual(command[command.index("--test") + 1], "git_blob_file")
        self.assertIn("--no-default-features", command)
        self.assertEqual(command[command.index("--features") + 1], "native,git,experimental")
        self.assertNotIn("--all-features", command)
        from benchmarks.revisions import SUITE_BUILD_SPECS
        with mock.patch.dict(SUITE_BUILD_SPECS, {"alias-probe": SUITE_BUILD_SPECS["git-blob-file"]}):
            self.assertEqual(runner.build_commands(["git-blob-file", "alias-probe"], pathlib.Path("/build")), commands)
        args = runner.suite_arguments("git-blob-file", pathlib.Path("/binaries"), "smoke", 1)
        self.assertIn("/binaries/git_blob_file", args)
        self.assertIn("--no-build", args)

    def test_build_retains_chunk_upload_completion_probe(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            probe = root / "chunk_upload_completion"
            probe.write_bytes(b"integration probe")

            def build(command, **kwargs):
                self.assertIn("test", command)
                self.assertEqual(command[command.index("--test") + 1], "chunk_upload_completion")
                kwargs["stdout"].write(json.dumps({
                    "reason": "compiler-artifact",
                    "target": {"kind": ["test"], "name": "chunk_upload_completion"},
                    "executable": str(probe),
                }) + "\n")

            with mock.patch.object(runner.subprocess, "run", side_effect=build):
                binaries = runner.build_binaries(root, root / "build", ["chunk-upload-completion"])
            self.assertEqual((binaries / "chunk_upload_completion").read_bytes(), b"integration probe")
            artifacts = json.loads((root / "artifacts.json").read_text())
            self.assertEqual(artifacts["chunk_upload_completion"]["sha256"], runner.fingerprint(probe))

    def test_chunk_upload_completion_builds_and_receives_its_integration_probe(self):
        commands = runner.build_commands(["chunk-upload-completion"], pathlib.Path("/build"))
        self.assertEqual(len(commands), 1)
        command = commands[0]
        self.assertIn("test", command)
        self.assertEqual(command[command.index("--test") + 1], "chunk_upload_completion")
        self.assertIn("--no-default-features", command)
        self.assertEqual(command[command.index("--features") + 1], "native,experimental")
        self.assertNotIn("--all-features", command)
        from benchmarks.revisions import SUITE_BUILD_SPECS
        with mock.patch.dict(SUITE_BUILD_SPECS, {"alias-probe": SUITE_BUILD_SPECS["chunk-upload-completion"]}):
            self.assertEqual(runner.build_commands(["chunk-upload-completion", "alias-probe"], pathlib.Path("/build")), commands)
        args = runner.suite_arguments("chunk-upload-completion", pathlib.Path("/binaries"), "smoke", 1)
        self.assertIn("/binaries/chunk_upload_completion", args)
        self.assertIn("--no-build", args)

    def test_rustfs_protocol_matrix_retains_failed_cases_in_all_ledger(self):
        with tempfile.TemporaryDirectory() as directory:
            output = pathlib.Path(directory) / "results"

            def run(command, log, timeout, environment):
                self.assertEqual(command[2:4], ["benchmarks.suites.pin_protocol_s3", "--profile"])
                pathlib.Path(command[-1]).write_text(json.dumps({
                    "configuration": {"writers": [1], "objects": [9], "faults": ["none"], "repetitions": 1},
                    "attempted_all": True,
                    "samples": [
                        {"status": "ok", "fresh_readback": True},
                        {"status": "failed", "fresh_readback": True},
                        {"status": "ok", "fresh_readback": True},
                    ],
                }))
                return {"status": "passed", "exit_code": 0}

            with mock.patch.object(runner, "execute", side_effect=run), \
                 mock.patch.object(runner.common, "environment_metadata", return_value={}):
                self.assertEqual(runner.main(["--suites", "pin-protocol-s3", "--output", str(output)]), 1)
            ledger = json.loads((output / "execution.json").read_text())
            self.assertFalse(ledger["complete"])
            self.assertEqual(ledger["entries"][0]["status"], "failed")
            self.assertEqual(ledger["entries"][0]["matrix"], {
                "expected_cases": 3, "recorded_cases": 3, "attempted_all": True,
                "failed_cases": 1, "unaudited_cases": 0,
            })

    def test_pack_probe_logs_do_not_collide_with_all_runner_logs(self):
        for name in ("git_pack_boundary", "git_pack_delayed"):
            suite = importlib.import_module(f"benchmarks.suites.{name}")
            with self.subTest(suite=name), tempfile.TemporaryDirectory() as directory:
                root = pathlib.Path(directory)
                binary = root / "probe"
                binary.write_bytes(b"probe fixture")
                output = root / "result.json"
                driver_log = output.with_suffix(".log")
                driver_log.write_text("all runner output\n")
                with mock.patch.object(suite.subprocess, "run", side_effect=RuntimeError("probe was started")):
                    with self.assertRaisesRegex(RuntimeError, "probe was started"):
                        suite.main(["--probe-binary", str(binary), "--output", str(output)])
                self.assertEqual(driver_log.read_text(), "all runner output\n")
                self.assertEqual(json.loads(output.read_text())["status"], "failed")

    def test_build_retains_git_fetch_and_cached_pack_examples(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            names = ("git_fetch_s3", "git_pack_cached")
            for name in names:
                (root / name).write_bytes(name.encode())

            def build(command, **kwargs):
                if "--example" in command:
                    for name in names:
                        kwargs["stdout"].write(json.dumps({
                            "reason": "compiler-artifact",
                            "target": {"kind": ["example"], "name": name},
                            "executable": str(root / name),
                        }) + "\n")

            with mock.patch.object(runner.subprocess, "run", side_effect=build):
                binaries = runner.build_binaries(root, root / "build")
            artifacts = json.loads((root / "artifacts.json").read_text())
            for name in names:
                self.assertEqual((binaries / name).read_bytes(), name.encode())
                self.assertEqual(artifacts[name]["sha256"], runner.fingerprint(root / name))

    def test_transfer_holds_rejects_missing_cases_and_preserves_samples(self):
        rows = [{"transport": transport, "scope": scope, "payload_bytes": size,
                 "gc": gc, "correctness": "passed"}
                for transport in ("local", "ssh-stdio") for scope in ("snapshot", "selected")
                for size in (4096, 4194304) for gc in (False, True)]
        for supplied, expected in [(rows, 0), (rows[:-1], 1)]:
            with self.subTest(count=len(supplied)), tempfile.TemporaryDirectory() as directory:
                base = pathlib.Path(directory)
                binaries = base / "binaries"
                binaries.mkdir()
                output = base / "results"
                orders = []
                def run(command, log, timeout, environment):
                    orders.append("CASITA_BENCH_TRANSFER_REVERSE" in environment)
                    log.write_text("\n".join(json.dumps(row) for row in supplied))
                    return {"status": "passed", "exit_code": 0}
                with mock.patch.object(runner, "execute", side_effect=run), \
                     mock.patch.object(runner.common, "environment_metadata", return_value={}):
                    result = runner.main(["--suites", "transfer-holds", "--repetitions", "2",
                                          "--bin-dir", str(binaries), "--output", str(output)])
                self.assertEqual(result, expected)
                samples = json.loads((output / "transfer-holds.json").read_text())["samples"]
                self.assertEqual(len(samples), len(supplied) * (2 if expected == 0 else 1))
                if expected == 0:
                    self.assertEqual(orders, [False, True])

    def test_retained_readers_requires_complete_reopen_matrix_and_existing_scenarios(self):
        suite = next(entry for entry in cli.entrypoints() if entry["id"] == "retained-readers")
        self.assertEqual(suite["reopen_publications"]["smoke"], [1, 4, 16])
        counts = suite["reopen_publications"]["standard"]
        self.assertIn(225, counts)
        rows = [dict(ownership=owner, readers_per_session=fanout, concurrent_gc=gc, correctness="passed")
                for owner in ("process", "durable") for fanout in (1, 32) for gc in (True, False)]
        rows.extend(dict(scenario="cleanup", publications=count, indexes_removed=count,
                         correctness="passed", repository_open_seconds=0.1) for count in counts)
        rows.extend(dict(scenario="reopen", publications=count, ledger_initialized=initialized, packs=count,
                         correctness="passed", repository_open_seconds=0.1, first_reader_seconds=0.01)
                    for count in counts for initialized in (False, True))
        runner.check_retained_readers(rows, counts)
        for invalid in [rows[1:], rows[:-1], [*rows[:-1], rows[-2]], [*rows[:-1], dict(rows[-1], packs=1)],
                        rows[:8] + rows[9:], rows[:8] + [dict(rows[8], indexes_removed=0)] + rows[9:]]:
            with self.assertRaises(runner.common.BenchmarkError):
                runner.check_retained_readers(invalid, counts)

    def test_online_holds_standard_covers_both_sizes_and_all_application_scenarios(self):
        with tempfile.TemporaryDirectory() as directory:
            base = pathlib.Path(directory)
            binaries = base / "binaries"
            binaries.mkdir()
            output = base / "results"
            sizes = []
            def successful_run(command, log, timeout, environment):
                sizes.append(int(environment["CASITA_BENCH_IMPORTS"]))
                self.assertEqual(environment["CASITA_BENCH_FILES"], "16")
                self.assertEqual(environment["CASITA_BENCH_READER_SCOPE"], "application")
                self.assertNotIn("CASITA_BENCH_SCENARIO", environment)
                log.write_text("\n".join(json.dumps({"scenario": scenario, "imports": sizes[-1]})
                    for scenario in ["imports", "imports_readers", "imports_gc", "imports_readers_gc"]))
                return {"status": "passed", "exit_code": 0}
            with mock.patch.object(runner, "execute", side_effect=successful_run), \
                 mock.patch.object(runner.common, "environment_metadata", return_value={}), \
                 mock.patch.dict(runner.os.environ, {"CASITA_BENCH_SCENARIO": "imports", "CASITA_BENCH_READER_SCOPE": "snapshot"}):
                result = runner.main(["--suites", "online-holds", "--profile", "standard",
                                      "--repetitions", "2", "--bin-dir", str(binaries), "--output", str(output)])
            self.assertEqual(result, 0)
            self.assertEqual(sizes, [60, 60, 300, 300])
            self.assertTrue(json.loads((output / "execution.json").read_text())["complete"])
            samples = json.loads((output / "online-holds.json").read_text())["samples"]
            self.assertEqual(len(samples), 16)
            self.assertEqual({(row["imports"], row["repetition"]) for row in samples},
                             {(60, 0), (60, 1), (300, 0), (300, 1)})

    def test_online_holds_preserves_completed_samples_when_later_scenario_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            base = pathlib.Path(directory)
            binaries = base / "binaries"
            binaries.mkdir()
            output = base / "results"
            def failed_run(command, log, timeout, environment):
                self.assertEqual(environment["CASITA_BENCH_IMPORTS"], "3")
                self.assertEqual(environment["CASITA_BENCH_FILES"], "2")
                log.write_text('{"scenario":"imports"}\ncollection failed\n')
                return {"status": "failed", "exit_code": 1}
            with mock.patch.object(runner, "execute", side_effect=failed_run), \
                 mock.patch.object(runner.common, "environment_metadata", return_value={}):
                result = runner.main(["--suites", "online-holds", "--profile", "smoke",
                                      "--bin-dir", str(binaries), "--output", str(output)])
            self.assertEqual(result, 1)
            self.assertFalse(json.loads((output / "execution.json").read_text())["complete"])
            self.assertEqual(json.loads((output / "online-holds.json").read_text())["samples"],
                             [{"scenario": "imports", "repetition": 0}])

    def test_every_cargo_benchmark_has_a_registered_runner(self):
        cargo = tomllib.loads((cli.ROOT / "crates/casita/Cargo.toml").read_text())
        declared = {target["name"] for target in cargo["bench"]}
        self.assertEqual(declared, set(runner.CORE_BENCHES) | {"gix_odb", "online_holds", "retained_readers", "transfer_holds", "root_prefix"})
        holds = next(entry for entry in cli.entrypoints() if entry["id"] == "online-holds")
        self.assertEqual(holds["target"][-2:], ["--bench", "online_holds"])
        core = next(entry for entry in cli.entrypoints() if entry["id"] == "core-primitives")
        targets = core["target"]
        selected = {targets[index + 1] for index, argument in enumerate(targets) if argument == "--bench"}
        self.assertEqual(selected, set(runner.CORE_BENCHES))

    def test_every_suite_has_a_bounded_configuration(self):
        self.assertEqual(set(runner.SMOKE) | {"core-primitives", "online-holds", "retained-readers", "transfer-holds", "remote-pin-cost", "root-prefix"}, {entry["id"] for entry in cli.entrypoints()})
        for entry in cli.entrypoints():
            identifier = entry["id"]
            if identifier in {"core-primitives", "online-holds", "retained-readers", "transfer-holds", "remote-pin-cost", "root-prefix"}:
                continue
            args = runner.suite_arguments(identifier, pathlib.Path("/binaries"), "smoke", 1)
            module = importlib.import_module(entry["target"])
            if hasattr(module, "build_parser"):
                extras = ["--s3-url", "s3://bucket/test"] if identifier == "s3-pack" else []
                if identifier == "gcc-reopen":
                    extras += ["--snapshot", "/snapshot"]
                if identifier == "nixpkgs":
                    extras += ["--nixpkgs", "/source"]
                module.build_parser().parse_args([*args, *extras, "--output", "/result.json"])

    def test_nonzero_and_timeout_have_explicit_results(self):
        with tempfile.TemporaryDirectory() as directory:
            log = pathlib.Path(directory) / "log"
            failed = runner.execute([sys.executable, "-c", "raise SystemExit(7)"], log, 10)
            self.assertEqual((failed["status"], failed["exit_code"]), ("failed", 7))
            timed = runner.execute([sys.executable, "-c", "import time; time.sleep(30)"], log, 0.05)
            self.assertEqual(timed["status"], "timeout")

    def test_registry_default_arguments_reach_the_module(self):
        module = mock.Mock()
        module.main.return_value = 0
        with mock.patch.object(cli.importlib, "import_module", return_value=module):
            cli.run_entrypoint({"kind": "module", "target": "unused", "id": "test", "default_arguments": ["--probe", "chosen"]}, ["--iterations", "3"])
        module.main.assert_called_once_with(["--probe", "chosen", "--iterations", "3"])
