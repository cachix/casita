import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from benchmarks import all as runner
from benchmarks.suites import gcc_reopen as suite


class GccReopenTests(unittest.TestCase):
    def test_aggregate_uses_shared_reader_binary(self):
        commands = runner.build_commands(["gcc-reopen", "retained-readers"], Path("/build"))
        self.assertEqual(len(commands), 1)
        self.assertEqual(commands[0].count("retained_readers"), 1)
        args = runner.suite_arguments("gcc-reopen", Path("/bin"), "standard", 7)
        self.assertEqual(args, ["--probe-binary", "/bin/retained_readers", "--include-unsynced", "--repetitions", "7"])

    def test_separate_clones_and_alternating_pairs(self):
        expected = {suite.COMPILER: "key"}
        binaries = {"baseline": "old", "candidate": "new"}
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "snapshot"
            snapshot.mkdir()
            with (mock.patch.object(suite, "roots", return_value=expected),
                  mock.patch.object(suite, "clone") as clone,
                  mock.patch.object(suite, "measure", return_value={}) as measure,
                  mock.patch.object(suite, "idle_cpu", side_effect=range(5))):
                rows = list(suite.samples(snapshot, binaries, 2))
        self.assertEqual([r["variant"] for r in rows], ["baseline", "candidate"] * 2 +
                         ["candidate", "baseline"] * 2)
        self.assertEqual([r["logical_cpu"] for r in rows], [1, 1, 2, 2, 3, 3, 4, 4])
        stores = [call.args[1] for call in clone.call_args_list]
        self.assertEqual(len(set(stores)), 9)
        states = [False, False, False, True, True, True, True, False, False]
        self.assertEqual([call.args[2] for call in measure.call_args_list], states)
        for call, initialized in zip(clone.call_args_list, states, strict=True):
            self.assertEqual(call.args[0], stores[0] if initialized else snapshot)
            self.assertEqual(call.kwargs["durable_only"], not initialized)

    def test_rejects_pending_wal_and_different_original_fixture(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Path(directory)
            (store / "casita.sqlite-wal").write_bytes(b"pending")
            with self.assertRaisesRegex(suite.BenchmarkError, "empty WAL"):
                suite.roots(store)
            (store / "casita.sqlite").touch()
            packs = store / "blobs/packs/b3/aa"
            packs.mkdir(parents=True)
            (packs / "pack").touch()
            with mock.patch.object(suite.sys, "platform", "linux"):
                with self.assertRaisesRegex(suite.BenchmarkError, "original"):
                    suite.main(["--snapshot", directory, "--probe-binary", "unused",
                                "--require-original", "--output", str(store / "result")])

    def test_clone_sync_control(self):
        with (tempfile.TemporaryDirectory() as directory,
              mock.patch.object(suite.subprocess, "run") as copy,
              mock.patch.object(suite.os, "fsync") as sync):
            source = Path(directory) / "source"
            suite.clone(source, directory, durable_only=True, sync=False)
            sync.assert_not_called()
            self.assertIn("--reflink=always", copy.call_args.args[0])
            self.assertIn(source / "casita.sqlite", copy.call_args.args[0])
            suite.clone(source, directory, durable_only=False)
            sync.assert_called_once()

    def test_measurement_requires_identity_and_both_cpu_timings(self):
        row = dict(scenario="gcc-reopen", correctness="passed", ledger_initialized=True,
                   repository_open_seconds=0.1, first_reader_seconds=0.01,
                   repository_open_cpu_seconds=0.08, first_reader_cpu_seconds=0.005)
        with tempfile.TemporaryDirectory() as directory:
            store = Path(directory)
            with (store / suite.LEDGER).open("wb") as ledger:
                ledger.truncate(2**21)
            with (mock.patch.object(suite, "roots", return_value={"root": "key"}),
                  mock.patch.object(suite.subprocess, "check_output") as run):
                run.return_value = json.dumps(row)
                self.assertEqual(suite.measure("probe", store, True, {"root": "key"}, 1), row)
                with self.assertRaises(suite.BenchmarkError):
                    suite.measure("probe", store, True, {"root": "other"}, 1)
                for change in (dict(ledger_initialized=False), dict(first_reader_cpu_seconds=None),
                               dict(repository_open_cpu_seconds=float("nan")), dict(correctness="failed")):
                    run.return_value = json.dumps({**row, **change})
                    with self.assertRaises(suite.BenchmarkError):
                        suite.measure("probe", store, True, {"root": "key"}, 1)
