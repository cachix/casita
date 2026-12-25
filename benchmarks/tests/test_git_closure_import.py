import json
import os
import pathlib
import sys
import tempfile
import unittest

from benchmarks.suites import git_closure_import as suite

FAKE_PROBE = r'''import json, os
count = int(os.environ["CASITA_GIT_CLOSURE_FILES"])
for operation in ["cold", "warm", "subtree-delta", "wide-delta"]:
    new, reused = {"cold": (count + 2, 0), "warm": (0, 1), "subtree-delta": (2, 1), "wide-delta": (2, count)}[operation]
    print(("test benchmark_git_closure_import ... " if operation == "cold" else "") + "git_closure_sample " + json.dumps(dict(operation=operation, files=count,
        packed=os.environ["CASITA_GIT_CLOSURE_PACKED"] == "1",
        max_buffered_bytes=int(os.environ["CASITA_GIT_CLOSURE_BYTES"]),
        backend=os.environ["CASITA_GIT_CLOSURE_BACKEND"],
        file_bytes=int(os.environ["CASITA_GIT_CLOSURE_FILE_BYTES"]),
        content=os.environ["CASITA_GIT_CLOSURE_CONTENT"],
        concurrency=int(os.environ["CASITA_GIT_CLOSURE_CONCURRENCY"]),
        root="fixture-root", wall_nanos=1000, imported_objects=new, reused_objects=reused,
        source_bytes=0 if operation == "warm" else 1,
        witness_policy=POLICY, blob_witnesses=BLOB_WITNESSES,
        correctness="exact imported/reused counts and exhaustive closure verification")))
print("test result: ok. 1 passed; 0 failed;")
'''
# Every imported blob keeps a witness: the cold tree's files plus one new
# leaf per delta.
STORED = 'count + {"cold": 0, "warm": 0, "subtree-delta": 1, "wide-delta": 2}[operation]'


def write_probe(path, policy='"derived-blobs"', blob_witnesses="0"):
    """A fake probe; its defaults reproduce a correct derived-blobs probe."""
    path.write_text("#!" + sys.executable + "\n"
                    + FAKE_PROBE.replace("POLICY", policy).replace("BLOB_WITNESSES", blob_witnesses))
    path.chmod(0o755)


class GitClosureBenchmarkTests(unittest.TestCase):
    def test_rejects_stale_build_manifests_and_mismatched_dependency_locks(self):
        import hashlib
        from unittest import mock
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            binaries = [root / "baseline", root / "candidate"]
            for i, binary in enumerate(binaries):
                binary.write_bytes(bytes([i]))
                pathlib.Path(str(binary) + ".build.json").write_text(json.dumps(dict(
                    executable_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                    lockfile_sha256=str(i), features="native,git,experimental", default_features=False)))
            args = ["--probe-binary", str(binaries[1]), "--baseline-binary", str(binaries[0]),
                    "--no-build", "--output", str(root / "report.json")]
            with mock.patch.object(suite.common, "measured_command", side_effect=AssertionError("incompatible builds must not run")):
                with self.assertRaisesRegex(suite.common.BenchmarkError, "lockfile"):
                    suite.main(args)
                binaries[0].write_bytes(b"replaced executable")
                with self.assertRaisesRegex(suite.common.BenchmarkError, "fingerprint"):
                    suite.main(args)

    def test_automatic_build_allows_a_fresh_checkout_to_resolve_dependencies(self):
        from unittest import mock
        with tempfile.TemporaryDirectory() as directory:
            with mock.patch.object(suite.subprocess, "run", side_effect=RuntimeError("build reached")) as build:
                with self.assertRaisesRegex(RuntimeError, "build reached"):
                    suite.main(["--output", str(pathlib.Path(directory) / "result.json")])
            command = build.call_args.args[0]
            self.assertEqual(command[:2], ["cargo", "test"])
            self.assertNotIn("--offline", command)
            self.assertNotIn("--locked", command)
            self.assertIn("--no-default-features", command)
            self.assertEqual(command[command.index("--features") + 1], "native,git,experimental")

    def test_revision_build_matches_the_evaluator_library_features(self):
        from benchmarks import revisions
        spec = revisions.SUITE_BUILD_SPECS["git-closure-import"]
        arguments = spec.cargo_arguments
        self.assertIn("--no-default-features", arguments)
        self.assertEqual(arguments[arguments.index("--features") + 1], "native,git,experimental")

    def test_paired_summary_uses_matching_repetitions_and_rejects_different_roots(self):
        rows = []
        for repetition, seconds in enumerate([10, 20, 30, 40, 50]):
            for variant, scale in [("baseline", 1), ("candidate", 0.5)]:
                rows.append(dict(operation="cold", backend="local", files=3,
                    file_bytes=1024, content="random", packed=True, concurrency=4,
                    max_buffered_bytes=4096, repetition=repetition, variant=variant,
                    wall_seconds=seconds * scale, root="same root"))
        summary, = suite.summarize_pairs(rows)
        self.assertEqual(summary["pairs"], 5)
        self.assertEqual(summary["baseline_median_seconds"], 30)
        self.assertEqual(summary["candidate_median_seconds"], 15)
        self.assertEqual(summary["median_paired_reduction_percent"], 50)
        self.assertTrue(summary["enough_samples"])
        rows[-1]["root"] = "different root"
        with self.assertRaisesRegex(suite.common.BenchmarkError, "root"):
            suite.summarize_pairs(rows)

    def test_paired_summary_reports_import_resources_when_every_pair_has_them(self):
        rows = []
        for repetition in range(2):
            for variant, written, peak in [("baseline", 200, 100), ("candidate", 150, 100)]:
                rows.append(dict(operation="cold", backend="local", files=3,
                    file_bytes=1024, content="random", packed=True, concurrency=4,
                    max_buffered_bytes=4096, repetition=repetition, variant=variant,
                    wall_seconds=1, root="same root", written_bytes=written, peak_rss_bytes=peak))
        summary, = suite.summarize_pairs(rows)
        self.assertEqual(summary["baseline_median_written_bytes"], 200)
        self.assertEqual(summary["candidate_median_written_bytes"], 150)
        self.assertEqual(summary["median_paired_written_bytes_reduction_percent"], 25)
        self.assertEqual(summary["minimum_paired_written_bytes_reduction_percent"], 25)
        self.assertEqual(summary["maximum_paired_written_bytes_reduction_percent"], 25)
        self.assertEqual(summary["median_paired_peak_rss_bytes_reduction_percent"], 0)
        # An older probe, or a zero baseline, leaves the resource unsummarized.
        rows[0]["written_bytes"] = None
        rows[2]["peak_rss_bytes"] = 0
        summary, = suite.summarize_pairs(rows)
        self.assertNotIn("median_paired_written_bytes_reduction_percent", summary)
        self.assertNotIn("median_paired_peak_rss_bytes_reduction_percent", summary)
        self.assertEqual(summary["median_paired_reduction_percent"], 0)

    def test_process_peak_covers_setup_imports_audits_and_exit(self):
        rows = [dict(prior_peak_rss_bytes=400, peak_rss_bytes=300),
                dict(prior_peak_rss_bytes=350, peak_rss_bytes=200)]
        self.assertEqual(suite.process_peak(500, rows), 500)
        self.assertEqual(suite.process_peak(100, rows), 400)
        rows[0]["prior_peak_rss_bytes"] = 100
        self.assertEqual(suite.process_peak(100, rows), 350)
        rows[1]["prior_peak_rss_bytes"] = 100
        self.assertEqual(suite.process_peak(100, rows), 300)
        self.assertEqual(suite.process_peak(100, [{}, dict(peak_rss_bytes=None)]), 100)
        for field in ("prior_peak_rss_bytes", "peak_rss_bytes"):
            for invalid in (True, 0, -1, 1.5):
                with self.subTest(field=field, invalid=invalid), self.assertRaises(suite.common.BenchmarkError):
                    suite.process_peak(100, [{field: invalid}])

    def test_rotation_profile_keeps_gates_for_custom_counts(self):
        args = ["--rotation-profile", "--output", "result.json", "--counts"]
        self.assertEqual(suite.parse_args([*args, "32769"]).expected_rotations, {32769: 1})
        with self.assertRaises(SystemExit):
            suite.parse_args([*args, "3"])
        custom = suite.parse_args([*args, "3", "--expected-rotations", "3=0"])
        self.assertEqual(custom.expected_rotations, {3: 0})

    def test_rotation_waits_for_the_next_decode_group(self):
        for backend, capacity in [("local", 32768), ("memory", 512)]:
            for concurrency, budget, last in [
                (1, 65536, capacity - 2),
                (16, 1023, capacity - 2),
                (3, 65536, capacity - 1),
                (16, 65536, capacity),
            ]:
                with self.subTest(backend=backend, concurrency=concurrency, budget=budget):
                    for writers in (0, 1, 3):
                        end = last + writers * capacity
                        self.assertEqual(
                            [suite.cold_rotations(n, backend, 1024, budget, concurrency)
                             for n in (end, end + 1)],
                            [writers, writers + 1],
                        )

    def test_mixed_rotation_needs_an_override_only_when_group_size_varies(self):
        args = ["--rotation-profile", "--counts", "32768", "--output", "result.json",
                "--content", "mixed", "--file-bytes", "2048"]
        self.assertEqual(suite.parse_args(args).expected_rotations, {32768: 0})
        limited = [*args, "--max-buffered-bytes", "2048"]
        with self.assertRaises(SystemExit):
            suite.parse_args(limited)
        custom = suite.parse_args([*limited, "--expected-rotations", "32768=1"])
        self.assertEqual(custom.expected_rotations, {32768: 1})

    def test_rotation_gate_distinguishes_concurrency_in_one_run(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            probe, output = root / "probe", root / "result.json"
            write_probe(probe)
            probe.write_text(probe.read_text().replace(
                'root="fixture-root",',
                'root="fixture-root", writer_rotations=int(operation == "cold" and '
                'os.environ["CASITA_GIT_CLOSURE_CONCURRENCY"] == "1"),'))
            args = ["--rotation-profile", "--counts", "32768", "--concurrency", "1,16",
                    "--backend", "local", "--layout", "loose", "--max-buffered-bytes", "67108864",
                    "--no-build", "--probe-binary", str(probe), "--output", str(output)]
            self.assertEqual(suite.main(args), 0)
            rows = json.loads(output.read_text())["samples"]
            self.assertEqual([(row["concurrency"], row["expected_writer_rotations"])
                              for row in rows if row["operation"] == "cold"], [(1, 1), (16, 0)])
            with self.assertRaisesRegex(suite.common.BenchmarkError, "rotated its writer"):
                suite.main([*args, "--expected-rotations", "32768=0"])

    def test_revision_runner_exempts_only_the_selected_baseline_from_rotation_counts(self):
        from unittest import mock
        from benchmarks import revisions

        selected = [revisions.RevisionSpec(name, name, name, digit * 40)
                    for name, digit in [("new", "a"), ("old", "b")]]
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            new, old, output = root / "new", root / "old", root / "output"
            write_probe(old)
            write_probe(new)
            new.write_text(new.read_text().replace(
                'root="fixture-root",',
                'root="fixture-root", writer_rotations=int(operation == "cold" and count > 32768),'))
            with (
                mock.patch.object(revisions, "resolve_revisions", return_value=selected),
                mock.patch.object(revisions, "git_output", side_effect=lambda args: "" if args[0] == "status" else "f" * 40),
                mock.patch.object(suite.common, "environment_metadata", return_value={}),
            ):
                self.assertEqual(revisions.main([
                    "new", "old", "--suite", "git-closure-import-rotation", "--baseline", "old",
                    "--artifact", f"new={new}", "--artifact", f"old={old}", "--repetitions", "1",
                    "--output-dir", str(output), "--", "--profile", "smoke",
                ]), 0)
            series = json.loads((output / "series.json").read_text())
            self.assertEqual(sum(row["metric"] == "wall_seconds" for row in series["rows"]), 8)
            for label, role in [("new", "candidate"), ("old", "baseline")]:
                report = json.loads((output / "artifacts" / f"{label}-round-001.json").read_text())
                self.assertEqual({sample["variant"] for sample in report["samples"]}, {role})
            with self.assertRaisesRegex(suite.common.BenchmarkError, "rotated its writer"):
                suite.main(["--rotation-profile", "--profile", "smoke", "--probe-binary", str(old),
                            "--no-build", "--output", str(root / "missing-counter.json")])

    def test_expected_rotations_gate_every_candidate_cold_import(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            candidate, baseline = root / "candidate", root / "baseline"
            write_probe(candidate)
            # Only cold imports of more than three files rotate this fake writer.
            candidate.write_text(candidate.read_text().replace(
                'root="fixture-root",',
                'root="fixture-root", writer_rotations=int(operation == "cold" and count > 3),'))
            write_probe(baseline)
            baseline.write_text(baseline.read_text().replace(
                'root="fixture-root",', 'root="fixture-root", writer_rotations=0,'))
            arguments = ["--no-build", "--output", str(root / "result.json"), "--counts", "3,4",
                      "--max-buffered-bytes", "1024", "--layout", "loose", "--backend", "local"]
            # A baseline that predates rotation is not held to the expectation.
            self.assertEqual(suite.main(["--probe-binary", str(candidate), "--baseline-binary", str(baseline),
                                         "--expected-rotations", "3=0,4=1", *arguments]), 0)
            report = json.loads((root / "result.json").read_text())
            self.assertEqual(report["configuration"]["expected_rotations"], {"3": 0, "4": 1})
            for expected, probe in [("3=0,4=2", candidate), ("3=0,4=1", baseline)]:
                with self.subTest(expected=expected, probe=probe.name):
                    with self.assertRaisesRegex(suite.common.BenchmarkError, "rotated its writer"):
                        suite.main(["--probe-binary", str(probe), "--expected-rotations", expected, *arguments])
            with self.assertRaises(SystemExit):
                suite.main(["--probe-binary", str(candidate), "--expected-rotations", "3=0", *arguments])
        for invalid in ["3", "3=-1", "0=1", "3=0,3=1", "x=1"]:
            with self.subTest(invalid=invalid):
                with self.assertRaises(suite.argparse.ArgumentTypeError):
                    suite.rotation_expectations(invalid)

    def test_rejects_invalid_import_resource_measurements(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            for field, invalid in [(field, value) for field in ["written_bytes", "writer_rotations"]
                                   for value in ["-1", "1.5", "True"]]:
                with self.subTest(field=field, invalid=invalid):
                    probe = root / "probe"
                    write_probe(probe)
                    probe.write_text(probe.read_text().replace(
                        "root=\"fixture-root\",", f"root=\"fixture-root\", {field}={invalid},"))
                    with self.assertRaisesRegex(suite.common.BenchmarkError, "correctness gate"):
                        suite.main(["--probe-binary", str(probe), "--no-build",
                                    "--output", str(root / "result.json"), "--counts", "3",
                                    "--max-buffered-bytes", "1024", "--layout", "loose",
                                    "--backend", "local"])

    def test_paired_summary_requires_nonempty_root_identities(self):
        rows = [dict(operation="cold", backend="local", files=3,
                     file_bytes=1024, content="random", packed=True, concurrency=4,
                     max_buffered_bytes=4096, repetition=0, variant=variant,
                     wall_seconds=seconds)
                for variant, seconds in [("baseline", 10), ("candidate", 5)]]
        for invalid in [None, "", 0]:
            with self.subTest(root=invalid):
                for row in rows:
                    row["root"] = invalid
                with self.assertRaisesRegex(suite.common.BenchmarkError, "root"):
                    suite.summarize_pairs(rows)
        for row in rows:
            del row["root"]
        with self.assertRaisesRegex(suite.common.BenchmarkError, "root"):
            suite.summarize_pairs(rows)

    def test_runs_requested_matrix_with_serial_libtest_sample_prefix(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            probe = root / "probe"
            write_probe(probe)
            output = root / "result.json"
            self.assertEqual(suite.main([
                "--probe-binary", str(probe), "--no-build", "--output", str(output),
                "--counts", "3", "--max-buffered-bytes", "1024", "--layout", "packed",
                "--backend", "both", "--file-bytes", "1024,262144",
                "--concurrency", "1,4", "--content", "random",
            ]), 0)
            report = json.loads(output.read_text())
            self.assertTrue(report["complete"])
            self.assertEqual(len(report["samples"]), 32)
            self.assertEqual({(r["backend"], r["file_bytes"], r["concurrency"])
                              for r in report["samples"]},
                             {(backend, size, workers) for backend in ["memory", "local"]
                              for size in [1024, 262144] for workers in [1, 4]})
            baseline = root / "baseline"
            baseline.write_text(probe.read_text() + "\n# separate baseline executable\n")
            baseline.chmod(0o755)
            paired = root / "paired.json"
            original_affinity = os.sched_getaffinity(0) if hasattr(os, "sched_getaffinity") else None
            affinity_args = (["--cpu-affinity", str(min(original_affinity))]
                             if original_affinity else [])
            self.assertEqual(suite.main([
                "--probe-binary", str(probe), "--baseline-binary", str(baseline),
                "--no-build", "--output", str(paired), "--counts", "3",
                "--max-buffered-bytes", "1024", "--layout", "loose", "--backend", "local",
                "--file-bytes", "1024", "--concurrency", "1", "--repetitions", "2",
                *affinity_args,
            ]), 0)
            report = json.loads(paired.read_text())
            self.assertEqual([p["variant"] for p in report["processes"]],
                             ["baseline", "candidate", "candidate", "baseline"])
            self.assertEqual(len({a["sha256"] for a in report["artifacts"]}), 2)
            self.assertEqual(len(report["samples"]), 16)
            if original_affinity:
                self.assertEqual(report["environment"]["cpu_affinity"], [min(original_affinity)])
                self.assertEqual(os.sched_getaffinity(0), original_affinity)
            valid_probe = probe.read_text()
            for root_field in ["", "root=None, ", 'root="", ']:
                with self.subTest(root_field=root_field):
                    probe.write_text(valid_probe.replace('root="fixture-root", ', root_field))
                    with self.assertRaisesRegex(suite.common.BenchmarkError, "root"):
                        suite.main(["--probe-binary", str(probe), "--no-build",
                                    "--output", str(root / "invalid.json"),
                                    "--counts", "3", "--max-buffered-bytes", "1024",
                                    "--backend", "local", "--layout", "loose"])

    def test_standard_profile_covers_owned_writer_rotation_boundaries(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            probe = root / "probe"
            write_probe(probe)
            output = root / "result.json"
            suite.main(["--probe-binary", str(probe), "--no-build", "--output", str(output),
                        "--profile", "standard", "--max-buffered-bytes", "1024",
                        "--backend", "memory", "--layout", "loose"])
            report = json.loads(output.read_text())
            counts = {row["files"] for row in report["samples"]}
            # Each cold fixture adds two trees to these leaf counts; the
            # memory backend publishes 64 objects at a time.
            self.assertTrue({509, 510, 511, 1022, 1023} <= counts, counts)

    def test_blob_witnesses_must_match_the_probes_declared_witness_policy(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            probe = root / "probe"
            args = ["--probe-binary", str(probe), "--no-build", "--output", str(root / "r.json"),
                    "--counts", "3", "--max-buffered-bytes", "1024", "--backend", "memory", "--layout", "loose"]
            for declared, blob_witnesses, expected in [("derived-blobs", "0", [0, 0, 0, 0]),
                                                       ("stored-blobs", STORED, [3, 3, 4, 5])]:
                with self.subTest(declared=declared):
                    write_probe(probe, policy=f'"{declared}"', blob_witnesses=blob_witnesses)
                    self.assertEqual(suite.main(args), 0)
                    report = json.loads((root / "r.json").read_text())
                    self.assertEqual([row["blob_witnesses"] for row in report["samples"]], expected)
                    self.assertEqual(report["artifacts"][0]["witness_policy"], declared)
            # Witnessed blobs under derived-blobs; a delta blob left unwitnessed
            # under stored-blobs; or no count at all.
            for declared, blob_witnesses in [("derived-blobs", STORED), ("derived-blobs", "1"),
                                             ("stored-blobs", "count"), ("derived-blobs", "None")]:
                with self.subTest(declared=declared, blob_witnesses=blob_witnesses):
                    write_probe(probe, policy=f'"{declared}"', blob_witnesses=blob_witnesses)
                    with self.assertRaisesRegex(suite.common.BenchmarkError,
                                                f"under witness policy '{declared}' stored"):
                        suite.main(args)
            for policy in ['"unknown"', "None"]:
                with self.subTest(policy=policy):
                    write_probe(probe, policy=policy)
                    with self.assertRaisesRegex(suite.common.BenchmarkError, "unknown witness policy"):
                        suite.main(args)


if __name__ == "__main__":
    unittest.main()
