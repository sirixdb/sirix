"""REST-311. Synthetic observations only; never start a server or a timing process in CI."""
import importlib.util
import itertools
import json
import math
from pathlib import Path
from subprocess import CompletedProcess
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from test_bench_ledger import fake_environment, run_row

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

            def synthetic(case, record_timing):
                source = case["source"]
                attempts.append(source)
                record_timing(computed if source == "computed" else 190.0)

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


class DiffReadEvidenceTest(unittest.TestCase):
    """REST-311: every timed process survives rejection, outside the accepted statistics."""

    def test_interrupted_round_preserves_timings_before_propagating_failure(self):
        series = {
            "F1": ("recorded", "computed"),
            "F2": driver.SIZES,
            "Crossover": ("computed", "accumulated"),
        }
        for family, labels in series.items():
            for preceding in (0, 1):
                for stage in ("startup", "request", "body", "source", "json", "revisions", "counts",
                              "cleanup", "admission", "interrupt"):
                    for position in range(1 if stage == "admission" else len(labels)):
                        with self.subTest(family=family, preceding=preceding, stage=stage, position=position):
                            self.check_interruption(family, labels, preceding, stage, position)

    def check_interruption(self, family, labels, preceding, stage, position):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            run = run_row(fake_environment(base), tier="control")
            run["arms"] = {"head": run["arms"]["candidate"]}
            run["plan"] = {"min_processes": 10, "benchmarks": None}
            (base / driver.bench_ledger.RUN_FILE).write_text(json.dumps(run))
            ledger = base / "ledger.jsonl"
            cases = {label: dict(argv=["server"], origin="http://fixture", resource="/db/res",
                                 old=1, new=2, source=label if isinstance(label, str) else "recorded",
                                 counts={"updated": 10}) for label in labels}
            order = labels if preceding == 0 else labels[::-1]
            visit_order = labels * preceding + order
            fail_index = preceding * len(labels) + position
            processes = []
            error = KeyboardInterrupt("interrupted request") if stage == "interrupt" else OSError("fixture failure")

            def launch(*args, **kwargs):
                if len(processes) == fail_index and stage == "startup":
                    raise error
                process = MagicMock()
                process.poll.return_value = None
                if len(processes) == fail_index and stage == "cleanup":
                    process.wait.side_effect = error
                processes.append(process)
                return process

            def response(uri, **kwargs):
                result = MagicMock()
                result.__enter__.return_value = result
                result.status = 200
                if uri.endswith("/health"):
                    return result
                failed = len(processes) - 1 == fail_index
                current = visit_order[len(processes) - 1]
                result.headers = {"Sirix-Diff-Source": cases[current]["source"]}
                diff = {"old-revision": 1, "new-revision": 2, "totalChangeCounts": {"updated": 10}}
                if failed:
                    if stage in ("request", "interrupt"):
                        raise error
                    if stage == "body":
                        result.read.side_effect = error
                    if stage == "source":
                        result.headers = {"Sirix-Diff-Source": "wrong"}
                    if stage == "revisions":
                        diff["old-revision"] = 0
                    if stage == "counts":
                        diff["totalChangeCounts"] = {"updated": 0}
                result.read.return_value = b"{" if failed and stage == "json" else json.dumps({"diff": diff}).encode()
                return result

            probes = [CompletedProcess([], 0)] * (preceding * 2 + 1)
            if stage == "admission":
                probes.append(error)
            expected_error = ValueError if stage in ("source", "json", "revisions", "counts") else type(error)
            with patch.object(driver.subprocess, "Popen", side_effect=launch), \
                    patch.object(driver.subprocess, "run", side_effect=probes), \
                    patch.object(driver, "urlopen", side_effect=response), \
                    patch.object(driver.time, "perf_counter_ns", side_effect=itertools.count(0, 10_000_000)):
                with self.assertRaises(expected_error) as raised:
                    driver.run_series({"admit": ["probe"]}, base, ledger, family, "fixture", cases)
            if expected_error is not ValueError:
                self.assertIs(error, raised.exception)
            rows = driver.bench_ledger.read_ledger(ledger) if ledger.exists() else []
            measured = [row for row in rows if row["kind"] == "measurement"]
            completed = preceding * len(labels)
            interrupted = len(labels) if stage == "admission" else position + (stage != "startup")
            self.assertEqual(completed + interrupted, len(measured))
            self.assertEqual(list(range(1, len(measured) + 1)), [row["process"] for row in measured])
            self.assertEqual([10.0] * len(measured), [row["value"] for row in measured])
            self.assertEqual([True] * completed + [False] * interrupted, [row["accepted"] for row in measured])
            rejected = measured[completed:]
            self.assertEqual([str(label) for label in order[:interrupted]], [row["params"]["case"] for row in rejected])
            self.assertEqual([str(index) for index in range(1, interrupted + 1)],
                             [row["params"]["order"] for row in rejected])
            self.assertTrue(all(row["reject_reason"] for row in rejected))
            self.assertEqual(measured, driver.bench_ledger.load_measurements(base))
