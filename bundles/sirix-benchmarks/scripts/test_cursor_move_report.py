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
        self.stored = {"baseline": 5_000, "candidate": 5_000}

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
            self.log(arm, "counted nothing 100\ncounted move 100\n")

    def log(self, arm, counted):
        (self.directory / f"{arm}-JSON-FULL-READ-RANDOM" / "log.txt").write_text(
            f"starting\n{counted}stored {self.stored[arm]}\nsum 7\n", encoding="utf-8"
        )

    def test_the_empty_loop_is_no_part_of_an_operation(self):
        self.shapes(101_000, 51_000)
        status, out, _ = self.run_tool("counts", self.directory)
        self.assertEqual(0, status)
        self.assertIn("| JSON FULL READ RANDOM | move | 1000 → 500 | -50.0 % | 0.4 → 0.4 | 0.00 → 0.00 |", out)
        self.assertNotIn("nothing", out)

    def test_threads_of_a_dump_are_added_and_compiler_threads_left_out(self):
        """The JVM compiles at its own pace: what that costs is no part of an operation."""
        self.shapes(101_000, 101_000)
        for arm, compiled in (("baseline", 10_000), ("candidate", 90_000)):
            shape = self.directory / f"{arm}-JSON-FULL-READ-RANDOM"
            for path, thread, function, instructions in (
                (shape / "callgrind.out.2-02", "java", "(1) 0x1c69c290", 100_000),
                (shape / "callgrind.out.2-07", "worker", "(1) copy", 1_000),
                (shape / "callgrind.out.2-09", "compiler", "(4) CompileBroker::compiler_thread_loop()", compiled),
            ):
                path.write_text(
                    f"desc: Trigger: Client Request: move\n{EVENTS}fn={function}\n1 {instructions}\n"
                    f"totals: {instructions}\n",
                    encoding="utf-8",
                )
            (shape / "callgrind.out.2").unlink()
        status, out, _ = self.run_tool("counts", self.directory)
        self.assertEqual(0, status)
        self.assertIn("| move | 1000 → 1000 | +0.0 % |", out)

    def test_a_compiler_thread_is_known_by_any_of_its_dumps(self):
        """A compilation that outlasts an operation leaves a dump that does not name the thread's loop."""
        self.shapes(101_000, 101_000)
        shape = self.directory / "baseline-JSON-FULL-READ-RANDOM"
        for name, operation, function, instructions in (
            ("callgrind.out.1-10", "nothing", "(9) Compile::Optimize()", 90_000),
            ("callgrind.out.2-10", "move", "(4) CompileBroker::compiler_thread_loop()", 500),
        ):
            (shape / name).write_text(
                f"desc: Trigger: Client Request: {operation}\n{EVENTS}fn={function}\n1 {instructions}\n"
                f"totals: {instructions}\n",
                encoding="utf-8",
            )
        status, out, _ = self.run_tool("counts", self.directory)
        self.assertEqual(0, status)
        self.assertIn("| move | 1000 → 1000 | +0.0 % |", out)

    def test_only_the_empty_file_callgrind_opens_first_is_passed_over(self):
        self.shapes(101_000, 101_000)
        shape = self.directory / "candidate-JSON-FULL-READ-RANDOM"
        (shape / "callgrind.out").touch()
        self.assertEqual(0, self.run_tool("counts", self.directory)[0])
        (shape / "callgrind.out.3-02").touch()
        status, _, err = self.run_tool("counts", self.directory)
        self.assertEqual(2, status)
        self.assertIn("callgrind.out.3-02: not a callgrind profile", err)

    def test_an_operation_dumped_twice_is_refused(self):
        self.shapes(101_000, 101_000)
        self.dump("candidate-JSON-FULL-READ-RANDOM", 3, "move", 5)
        status, _, err = self.run_tool("counts", self.directory)
        self.assertEqual(2, status)
        self.assertIn("a second dump of move", err)

    def test_an_empty_loop_compiled_differently_makes_no_difference_between_the_arms(self):
        # The loop is the same source in both arms, but the compiler does not always treat it the same.
        for cheaper, dearer in (("baseline", "candidate"), ("candidate", "baseline")):
            self.dump(f"{cheaper}-JSON-FULL-READ-RANDOM", 1, "nothing", 1_000, 10)
            self.dump(f"{dearer}-JSON-FULL-READ-RANDOM", 1, "nothing", 9_000, 90)
            for arm in (cheaper, dearer):
                self.dump(f"{arm}-JSON-FULL-READ-RANDOM", 2, "move", 101_000, 110)
                self.log(arm, "counted nothing 100\ncounted move 100\n")
            status, out, _ = self.run_tool("counts", self.directory)
            self.assertEqual(0, status)
            self.assertIn("| move | 1000 → 1000 | +0.0 % | 1.0 → 1.0 | 0.00 → 0.00 |", out)

    def test_a_row_a_little_above_the_reference_is_named(self):
        for instructions, mark in ((101_100, " above"), (101_000, ""), (100_900, "")):
            self.shapes(101_000, instructions)
            status, out, _ = self.run_tool("counts", self.directory)
            self.assertEqual(0, status)
            self.assertIn(f" %{mark} |", out)
            self.assertEqual(bool(mark), "above" in out)

    def test_a_candidate_that_executes_more_fails(self):
        self.shapes(101_000, 103_100)
        status, out, _ = self.run_tool("counts", self.directory)
        self.assertEqual(1, status)
        self.assertIn("+2.1 % MORE", out)

    def test_noise_within_one_percent_does_not_fail(self):
        self.shapes(101_000, 101_900)
        self.assertEqual(0, self.run_tool("counts", self.directory)[0])

    def test_incomplete_counts_are_refused(self):
        self.shapes(101_000, 51_000)
        (self.directory / "candidate-JSON-FULL-READ-RANDOM" / "callgrind.out.2").unlink()
        status, out, err = self.run_tool("counts", self.directory)
        self.assertEqual((2, ""), (status, out))
        self.assertIn("counts of", err)
        (self.directory / "candidate-JSON-FULL-READ-RANDOM" / "callgrind.out.1").unlink()
        status, _, err = self.run_tool("counts", self.directory)
        self.assertEqual(2, status)
        self.assertIn("no dump of the empty loop", err)

    def test_one_arm_alone_is_refused(self):
        self.dump("baseline-JSON-FULL-READ-RANDOM", 1, "nothing", 1_000)
        self.assertEqual(2, self.run_tool("counts", self.directory)[0])

    def test_every_operation_is_divided_by_its_own_number(self):
        self.shapes(101_000, 51_000)
        for arm, instructions in (("baseline", 8_040), ("candidate", 4_040)):
            self.dump(f"{arm}-JSON-FULL-READ-RANDOM", 3, "commit", instructions)
            self.log(arm, "counted nothing 100\ncounted move 100\ncounted commit 4\n")
        status, out, _ = self.run_tool("counts", self.directory)
        self.assertEqual(0, status)
        self.assertIn("| commit | 2000 → 1000 |", out)
        self.assertIn("| move | 1000 → 500 |", out)

    def test_counts_without_a_number_of_operations_are_refused(self):
        for counted in ("counted nothing 100\n", "counted nothing 100\ncounted move 0\n"):
            self.shapes(101_000, 51_000)
            self.log("candidate", counted)
            self.assertEqual(2, self.run_tool("counts", self.directory)[0])

    def test_a_larger_store_fails(self):
        self.stored["candidate"] = 5_001
        self.shapes(101_000, 51_000)
        status, out, _ = self.run_tool("counts", self.directory)
        self.assertEqual(1, status)
        self.assertIn("stored JSON FULL READ RANDOM: 5000 → 5001 bytes MORE", out)
        self.assertIn("stored JSON FULL READ RANDOM: 5000 → 5000 bytes\n", self.equal_stores())

    def equal_stores(self):
        self.stored["candidate"] = 5_000
        self.shapes(101_000, 51_000)
        return self.run_tool("counts", self.directory)[1]

    def test_a_run_that_did_not_finish_is_refused(self):
        self.shapes(101_000, 51_000)
        (self.directory / "candidate-JSON-FULL-READ-RANDOM" / "log.txt").write_text("counted nothing 1\n", "utf-8")
        status, _, err = self.run_tool("counts", self.directory)
        self.assertEqual(2, status)
        self.assertIn("did not finish", err)

    def allocations(self, baseline, candidate):
        for arm, value in (("baseline", baseline), ("candidate", candidate)):
            (self.directory / f"{arm}-JSON-FULL-READ-RANDOM.txt").write_text(
                "some log line\nallocation JSON FULL READ RANDOM nothing 0.0\n"
                f"allocation JSON FULL READ RANDOM move {value}\nstored {self.stored[arm]}\nsum 7\n",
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

    def test_a_larger_store_fails_the_allocation_too(self):
        self.stored["candidate"] = 6_000
        self.allocations(24.0, 0.0)
        status, out, _ = self.run_tool("allocation", self.directory)
        self.assertEqual(1, status)
        self.assertIn("5000 → 6000 bytes MORE", out)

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
