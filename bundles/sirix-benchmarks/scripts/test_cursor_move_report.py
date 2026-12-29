"""Tests of cursor_move_report.py: what the kit must notice, derived from CURSOR_MOVE_GATE.md."""

import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parents[1] / "sirix-query" / "bench" / "common")]

import cursor_move_report as report  # noqa: E402

EVENTS = "events: Ir Dr Dw I1mr D1mr D1mw ILmr DLmr DLmw\n"


class CursorMoveReportTest(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.directory = Path(scratch.name)

    def run_tool(self, *arguments):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            status = report.main([str(argument) for argument in arguments])
        return status, out.getvalue(), err.getvalue()

    def dump(self, shape, number, operation, instructions, misses=0):
        shape_directory = self.directory / shape
        shape_directory.mkdir(exist_ok=True)
        (shape_directory / f"callgrind.out.{number}").write_text(
            f"desc: Trigger: Client Request: {operation}\n{EVENTS}"
            f"fn=(1) x\n1 {instructions}\ntotals: {instructions} 0 0 0 {misses} 0 0 0 0\n",
            encoding="utf-8",
        )

    def shapes(self, baseline, candidate):
        for arm, instructions in (("baseline", baseline), ("candidate", candidate)):
            self.dump(f"{arm}-JSON-FULL-READ-RANDOM", 1, "nothing", 1_000, 10)
            self.dump(f"{arm}-JSON-FULL-READ-RANDOM", 2, "move", instructions, 50)

    def test_the_empty_loop_is_no_part_of_an_operation(self):
        self.shapes(101_000, 51_000)
        status, out, _ = self.run_tool("counts", self.directory, "--operations", 100)
        self.assertEqual(0, status)
        self.assertIn("| JSON FULL READ RANDOM | move | 1000 → 500 | -50.0 % | 0.4 → 0.4 | 0.00 → 0.00 |", out)
        self.assertNotIn("nothing", out)

    def test_an_empty_loop_compiled_differently_makes_no_difference_between_the_arms(self):
        # The loop is the same source in both arms, but the compiler does not always treat it the same.
        for cheaper, dearer in (("baseline", "candidate"), ("candidate", "baseline")):
            self.dump(f"{cheaper}-JSON-FULL-READ-RANDOM", 1, "nothing", 1_000, 10)
            self.dump(f"{dearer}-JSON-FULL-READ-RANDOM", 1, "nothing", 9_000, 90)
            for arm in (cheaper, dearer):
                self.dump(f"{arm}-JSON-FULL-READ-RANDOM", 2, "move", 101_000, 110)
            status, out, _ = self.run_tool("counts", self.directory, "--operations", 100)
            self.assertEqual(0, status)
            self.assertIn("| move | 1000 → 1000 | +0.0 % | 1.0 → 1.0 | 0.00 → 0.00 |", out)

    def test_a_candidate_that_executes_more_fails(self):
        self.shapes(101_000, 103_100)
        status, out, _ = self.run_tool("counts", self.directory, "--operations", 100)
        self.assertEqual(1, status)
        self.assertIn("+2.1 % MORE", out)

    def test_noise_within_one_percent_does_not_fail(self):
        self.shapes(101_000, 101_900)
        self.assertEqual(0, self.run_tool("counts", self.directory, "--operations", 100)[0])

    def test_incomplete_counts_are_refused(self):
        self.shapes(101_000, 51_000)
        (self.directory / "candidate-JSON-FULL-READ-RANDOM" / "callgrind.out.2").unlink()
        status, out, err = self.run_tool("counts", self.directory, "--operations", 100)
        self.assertEqual((2, ""), (status, out))
        self.assertIn("same operations", err)
        (self.directory / "candidate-JSON-FULL-READ-RANDOM" / "callgrind.out.1").unlink()
        status, _, err = self.run_tool("counts", self.directory, "--operations", 100)
        self.assertEqual(2, status)
        self.assertIn("no dump of the empty loop", err)

    def test_one_arm_alone_is_refused(self):
        self.dump("baseline-JSON-FULL-READ-RANDOM", 1, "nothing", 1_000)
        self.assertEqual(2, self.run_tool("counts", self.directory, "--operations", 100)[0])

    def test_no_operations_are_refused(self):
        self.shapes(101_000, 51_000)
        self.assertEqual(2, self.run_tool("counts", self.directory, "--operations", 0)[0])

    def allocations(self, baseline, candidate):
        for arm, value in (("baseline", baseline), ("candidate", candidate)):
            (self.directory / f"{arm}-JSON-FULL-READ-RANDOM.txt").write_text(
                "some log line\nallocation JSON FULL READ RANDOM nothing 0.0\n"
                f"allocation JSON FULL READ RANDOM move {value}\nsum 7\n",
                encoding="utf-8",
            )

    def test_allocation_of_both_arms_is_shown(self):
        self.allocations(151.5, 0.0)
        status, out, _ = self.run_tool("allocation", self.directory)
        self.assertEqual(0, status)
        self.assertIn("| JSON FULL READ RANDOM | move | 151.5 → 0.0 |", out)

    def test_any_growth_of_allocation_fails(self):
        self.allocations(24.0, 24.01)
        status, out, _ = self.run_tool("allocation", self.directory)
        self.assertEqual(1, status)
        self.assertIn("MORE", out)

    def jmh(self, score, name):
        path = self.directory / name
        path.write_text(
            json.dumps(
                [
                    {
                        "benchmark": "io.sirix.benchmark.CursorMoveBenchmark.move",
                        "mode": "avgt",
                        "forks": 1,
                        "params": {"format": "JSON"},
                        "primaryMetric": {"score": score, "scoreUnit": "ns/op", "rawData": [[score]]},
                    }
                ]
            ),
            encoding="utf-8",
        )
        return path

    def test_pairs_become_differences(self):
        rows = self.directory / "rows.jsonl"
        text = ""
        for pair in (1, 2):
            for position, (arm, score) in enumerate((("baseline", 200.0), ("candidate", 100.0)), start=1):
                status, out, err = self.run_tool(
                    "rows", self.jmh(score, "x.json"), "--arm", arm, "--pair", pair, "--position", position
                )
                self.assertEqual((0, ""), (status, err))
                text += out
        rows.write_text(text, encoding="utf-8")
        status, out, _ = self.run_tool("differences", rows)
        self.assertEqual(0, status)
        self.assertIn("2 pair(s) -50.0 %", out)
        self.assertIn("too few pairs for a verdict", out)

    def test_a_damaged_result_is_refused(self):
        path = self.directory / "x.json"
        path.write_text("[]", encoding="utf-8")
        self.assertEqual(2, self.run_tool("rows", path, "--arm", "baseline", "--pair", 1, "--position", 1)[0])


if __name__ == "__main__":
    unittest.main()
