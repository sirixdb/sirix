"""REST-311. Synthetic observations only; never start a server or a timing process in CI."""
import importlib.util
import math
from pathlib import Path
from subprocess import CompletedProcess
import unittest
from unittest.mock import patch

DRIVER = (Path(__file__).resolve().parents[3] / "sirix-benchmarks/src/test/python/diff_read_benchmark.py")
spec = importlib.util.spec_from_file_location("diff_read_benchmark", DRIVER)
driver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(driver)


class DiffReadScalingTest(unittest.TestCase):
    @staticmethod
    def rounds(ratio, count=10, spread=0):
        # Vary absolute times substantially. Only within-round ratios make the measurements comparable.
        result = []
        for i in range(count):
            base = 100.0 ** (i % 3)
            factor = math.exp(spread if i % 2 else -spread)
            result.append(dict(zip(driver.SIZES, (base, base * ratio * factor, base * 2))))
        return result

    def test_each_large_size_is_judged_against_its_own_paired_baseline(self):
        for ratio, expected in [(1.99, "pass"), (2, "pass"), (2.01, "fail")]:
            with self.subTest(ratio=ratio):
                self.assertEqual([expected, "pass"], driver.scaling_verdict(self.rounds(ratio)))

    def test_large_spread_at_twenty_rounds(self):
        for ratio, expected in [(1.9, "unstable"), (2, "unstable"), (2.1, "unstable"), (4, "fail")]:
            with self.subTest(ratio=ratio):
                self.assertEqual([expected, "pass"], driver.scaling_verdict(self.rounds(ratio, 20, .5)))

    def test_incomplete_round_and_incorrect_stop_point(self):
        incomplete = self.rounds(1)
        del incomplete[4][1_000_000]
        with self.assertRaisesRegex(ValueError, "round 5"):
            driver.scaling_verdict(incomplete)
        for count in (9, 11, 21):
            with self.assertRaises(ValueError):
                driver.scaling_verdict(self.rounds(1, count))
        with self.assertRaises(ValueError):
            driver.scaling_verdict(self.rounds(2, 10, .5))

    def test_accumulation_requires_strict_improvement_over_computation(self):
        floor = math.log(1.04)
        for difference, threshold, expected in [
            (-0.10, 0.02, "accumulated"), (0.0, 0.0, "computed"), (0.1, 0.01, "computed"),
            (-0.08, 0.12, "computed"), (-0.08, 0.08, "computed"), (-floor, 0.0, "computed"),
        ]:
            with self.subTest(difference=difference, threshold=threshold):
                self.assertEqual(expected, driver.preferred_source(difference, threshold))

    def test_absolute_gate_rejects_whole_noisy_round_and_checks_each_source_median(self):
        for computed, passes in [(200.0, True), (200.01, False)]:
            attempts = []
            rows = []
            cases = {s: {"source": s} for s in ("recorded", "computed")}

            def synthetic(case):
                source = case["source"]
                attempts.append(source)
                return computed if source == "computed" else 190.0

            with patch.object(driver, "measurement", side_effect=synthetic), \
                    patch.object(driver.subprocess, "run") as admission, \
                    patch.object(driver.bench_ledger, "record", side_effect=lambda _, entries: rows.extend(entries)), \
                    patch.object(driver.bench_ledger, "commit"):
                admission.side_effect = [CompletedProcess([], code) for code in [0, 1] + [0, 0] * 10]
                verdict = driver.run_series({"admit": []}, None, None, "F1", "hashed", cases)
            self.assertEqual(passes, verdict["pass"])
            self.assertEqual(computed, verdict["median_ms"]["computed"])
            self.assertEqual(["recorded", "computed", "computed", "recorded"], attempts[:4])
            self.assertEqual([False, False] + [True] * 20, [r["accepted"] for r in rows])
