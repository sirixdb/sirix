"""Exercise the allocation gate's documented cohort contract through its CLI.

Synthetic JMH records use fixed allocation scores and the gate guide's required
method/content/width matrix. These reject collapsed widths, incomplete evidence,
and a per-cohort allocation loss without running a benchmark.
"""
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


CHECKER = Path(__file__).with_name("check-hot-leaf-allocation.py")
BENCHMARK = "io.sirix.page.HOTLeafCodecAllocationBenchmark."


def records(encoding, widths=("1", "9")):
    return [
        {
            "benchmark": BENCHMARK + method,
            "params": {"encoding": encoding, "content": content, "keyBytes": width},
            "secondaryMetrics": {
                "gc.alloc.rate.norm": {
                    "scoreUnit": "B/op",
                    "score": 100.0,
                    "rawData": [[100.0] * 3 for _ in range(5)],
                }
            },
        }
        for method in ("fullMaterialize", "uncachedSelection")
        for content in ("ZERO", "REPEATED")
        for width in widths
    ]


class AllocationCohortTest(unittest.TestCase):
    def check(self, baseline, encoded):
        with tempfile.TemporaryDirectory(dir=Path(__file__).parent) as directory:
            directory = Path(directory)
            raw = directory / "raw.json"
            candidate = directory / "encoded.json"
            raw.write_text(json.dumps(baseline))
            candidate.write_text(json.dumps(encoded))
            return subprocess.run(
                [sys.executable, str(CHECKER), str(raw), str(candidate)],
                capture_output=True, text=True, check=False,
            )

    def test_complete_cohorts_pass_and_label_every_width(self):
        result = self.check(records("RAW"), records("ENCODED"))
        self.assertEqual(0, result.returncode, result.stderr)
        labels = {tuple(line.split()[:4]) for line in result.stdout.splitlines()}
        self.assertEqual(
            {("PASS", BENCHMARK + method, content, "keyBytes=" + width)
             for method in ("fullMaterialize", "uncachedSelection")
             for content in ("ZERO", "REPEATED") for width in ("1", "9")},
            labels,
        )

    def test_mismatched_arm_widths_are_rejected(self):
        for raw_width, encoded_width in (("1", "9"), ("9", "1")):
            with self.subTest(raw=raw_width, encoded=encoded_width):
                result = self.check(records("RAW", (raw_width,)), records("ENCODED", (encoded_width,)))
                self.assertNotEqual(0, result.returncode)
                self.assertIn("fixtures must match", result.stderr)

    def test_each_width_is_required(self):
        for width in ("1", "9"):
            with self.subTest(only_width=width):
                result = self.check(records("RAW", (width,)), records("ENCODED", (width,)))
                self.assertNotEqual(0, result.returncode)
                self.assertIn("both key widths", result.stderr)

    def test_every_method_content_width_combination_is_required(self):
        for missing in range(8):
            with self.subTest(missing=missing):
                raw, encoded = records("RAW"), records("ENCODED")
                del raw[missing]
                del encoded[missing]
                result = self.check(raw, encoded)
                self.assertNotEqual(0, result.returncode)
                self.assertIn("both key widths", result.stderr)

    def test_duplicate_within_one_cohort_is_rejected_in_either_arm(self):
        for arm in ("RAW", "ENCODED"):
            with self.subTest(arm=arm):
                raw, encoded = records("RAW"), records("ENCODED")
                rows = raw if arm == "RAW" else encoded
                rows.append(copy.deepcopy(rows[0]))
                result = self.check(raw, encoded)
                self.assertNotEqual(0, result.returncode)
                self.assertIn("Duplicate fixture", result.stderr)

    def test_packed_allocation_loss_fails_and_labels_its_cohort(self):
        encoded = records("ENCODED")
        row = next(row for row in encoded if row["benchmark"] == BENCHMARK + "uncachedSelection"
                   and row["params"]["content"] == "REPEATED" and row["params"]["keyBytes"] == "9")
        metric = row["secondaryMetrics"]["gc.alloc.rate.norm"]
        metric["score"] = 102.0
        metric["rawData"] = [[102.0] * 3 for _ in range(5)]
        result = self.check(records("RAW"), encoded)
        self.assertEqual(1, result.returncode, result.stderr)
        failures = [line for line in result.stdout.splitlines() if line.startswith("FAIL ")]
        self.assertEqual(1, len(failures))
        self.assertEqual(
            ["FAIL", BENCHMARK + "uncachedSelection", "REPEATED", "keyBytes=9"],
            failures[0].split()[:4],
        )

    def test_missing_width_is_rejected(self):
        for arm in ("RAW", "ENCODED"):
            with self.subTest(arm=arm):
                raw, encoded = records("RAW"), records("ENCODED")
                rows = raw if arm == "RAW" else encoded
                for row in rows:
                    del row["params"]["keyBytes"]
                self.assertNotEqual(0, self.check(raw, encoded).returncode)

    def test_single_shot_batches_compare_logical_operation_allocation(self):
        # CONV-302 allocation legs report bytes per batch; 100 B/op in either arm
        # must remain equal even when their batches have different sizes.
        for raw_batch, encoded_batch in ((1, 1), (100_000, 100_000), (50_000, 100_000)):
            with self.subTest(raw_batch=raw_batch, encoded_batch=encoded_batch):
                raw, encoded = records("RAW"), records("ENCODED")
                for rows, batch in ((raw, raw_batch), (encoded, encoded_batch)):
                    for row in rows:
                        row["mode"] = "ss"
                        row["measurementBatchSize"] = batch
                        metric = row["secondaryMetrics"]["gc.alloc.rate.norm"]
                        metric["score"] *= batch
                        metric["rawData"] = [[value * batch for value in fork] for fork in metric["rawData"]]
                # A 768-byte batch residual is 0.00768 B/op, below the existing
                # 1 B/op noise allowance, as in the measured uncached selection.
                metric = encoded[-1]["secondaryMetrics"]["gc.alloc.rate.norm"]
                residual = 0.00768 * encoded_batch
                metric["score"] += residual
                metric["rawData"] = [[value + residual for value in fork] for fork in metric["rawData"]]
                result = self.check(raw, encoded)
                self.assertEqual(0, result.returncode, result.stdout + result.stderr)

                # Two extra bytes per logical operation are still a regression.
                metric["score"] += 2 * encoded_batch
                metric["rawData"] = [[value + 2 * encoded_batch for value in fork] for fork in metric["rawData"]]
                result = self.check(raw, encoded)
                self.assertEqual(1, result.returncode, result.stderr)
                self.assertTrue(any(line.startswith("FAIL ") and "keyBytes=9" in line
                                    for line in result.stdout.splitlines()))

    def test_single_shot_requires_a_positive_integer_batch_size(self):
        for batch in (0, -1, True, "100000", None):
            with self.subTest(batch=batch):
                raw, encoded = records("RAW"), records("ENCODED")
                for row in encoded:
                    row["mode"] = "ss"
                    if batch is not None:
                        row["measurementBatchSize"] = batch
                self.assertNotEqual(0, self.check(raw, encoded).returncode)


if __name__ == "__main__":
    unittest.main()
