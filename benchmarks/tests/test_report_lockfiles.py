import gzip
import hashlib
import json
import pathlib
import unittest


REPORTS = pathlib.Path(__file__).resolve().parents[1] / "reports"


class ReportLockfileTests(unittest.TestCase):
    def test_archived_locks_do_not_look_like_cargo_projects(self):
        # Dependabot tries to update a plain Cargo.lock even without a manifest.
        for lock in REPORTS.rglob("Cargo.lock"):
            self.assertTrue(
                lock.with_name("Cargo.toml").is_file(),
                f"Archive {lock.relative_to(REPORTS)} as Cargo.lock.gz",
            )

    def test_small_file_import_lock_matches_both_recorded_builds(self):
        report = REPORTS / "2026-09-13-small-file-import"
        lock = gzip.decompress((report / "Cargo.lock.gz").read_bytes())
        for name in ("initial-source.json", "source.json"):
            with self.subTest(name=name):
                source = json.loads((report / name).read_text())
                self.assertEqual(
                    hashlib.sha256(lock).hexdigest(), source["source_sha256"]["Cargo.lock"]
                )
