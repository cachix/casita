"""Checks for complete, non-overlapping local pressure measurements."""
import json
import unittest

from benchmarks.suites import build_cache_vacuum as profile
from benchmarks.suites.repository import BenchmarkError


def event(name, duration=0.01, end=0.9):
    return dict(phase=name, seconds=duration, finished_seconds=end)


def trace():
    return [event(name) for name in profile.VACUUM_PHASES if name != "prune_total"] + [
        event("physical_plan", 0.03), event("finish_deletions", 0.01)]


class VacuumProfileTests(unittest.TestCase):
    def setUp(self):
        self.metrics = {"cache_1024_selected_i0_vacuums": 2,
                        "cache_1024_selected_i0_eviction_nanos": 3_000_000_000,
                        "cache_1024_selected_i0_cleanup_nanos": 1_000_000_000}
        self.pressure = [event("pressure_candidates"), event("pressure_release"),
                         *trace(), event("pressure_vacuum", 1, 1.1),
                         event("pressure_release"), *trace(), event("prune_total", 0.2),
                         event("prune_db_retained", 0.18), event("pressure_vacuum", 1, 2.2)]
        self.cleanup = trace() + [event("prune_total", 0.1), event("prune_db_retained", 0.09)]

    def output(self):
        ledger = dict(journal_append_sync=dict(count=2, seconds=0.1))
        return "\n".join(f"vacuum_profile cache_1024_selected_i0 {stage} "
                         + json.dumps(dict(phases=events, ledger=ledger))
                         for stage, events in (("pressure", self.pressure), ("cleanup", self.cleanup)))

    def test_splits_passes_and_counts_nested_work_only_once(self):
        self.pressure[2:2] = [event("compact_pack", 0.006, 0.1), event("compact_pack", 0.006, 0.104)]
        case = profile.parse_profiles(self.output(), self.metrics)["cache_1024_selected_i0"]
        first, second = case["pressure"]["batches"]
        self.assertAlmostEqual(first["compaction"]["compact_pack"]["busy_seconds"], 0.01)
        self.assertFalse(first["pruned"])
        self.assertTrue(second["pruned"])
        self.assertAlmostEqual(second["other_seconds"], 0.72)
        self.assertEqual(case["cleanup"]["seconds"], 1)
        self.assertEqual(case["pressure"]["pin_ledger"]["journal_append_sync"]["count"], 2)

    def test_rejects_missing_repeated_or_malformed_windows(self):
        valid = self.output()
        for bad in (valid.splitlines()[0], valid + "\n" + valid, valid.replace('{"phases"', '{bad'),
                    valid.replace("journal_append_sync", "lost"), valid.replace('"count": 2', '"count": 0'),
                    valid.replace("physical_mark", "lost"), valid.replace("prune_db_retained", "lost"),
                    valid.replace("pressure_release", "pressure_vacuum"), valid.replace("0.18", "NaN"),
                    valid.replace("0.18", "0.28"),
                    valid.replace('"seconds": 0.01', '"seconds": 0.7')):
            with self.subTest(bad=bad[:90]), self.assertRaises(BenchmarkError):
                profile.parse_profiles(bad, self.metrics)

    def test_pruning_follows_the_hold_lifetime(self):
        self.cleanup = trace()
        with self.assertRaisesRegex(BenchmarkError, "after release"):
            profile.parse_profiles(self.output(), self.metrics)
        counts = {k.replace("selected", "snapshot"): v for k, v in self.metrics.items()}
        with self.assertRaisesRegex(BenchmarkError, "retained hold"):
            profile.parse_profiles(self.output().replace("selected", "snapshot"), counts)

    def test_requires_exact_number_of_completed_vacuums(self):
        self.metrics["cache_1024_selected_i0_vacuums"] = 3
        with self.assertRaisesRegex(BenchmarkError, "incomplete"):
            profile.parse_profiles(self.output(), self.metrics)
