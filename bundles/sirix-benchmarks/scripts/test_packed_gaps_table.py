#!/usr/bin/env python3
"""Tests of packed_gaps_table.py and of the refusals of packed-gaps-timing.sh."""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import packed_gaps_table as kit  # noqa: E402


class TableTest(unittest.TestCase):

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.out = Path(temporary.name)

    def write(self, name, *cases, answer="5"):
        path = self.out / name
        path.parent.mkdir(exist_ok=True)
        path.write_text("".join(f"CASE\t{case}\t10\t{time}\t{allocated}\t{reads}\t{written}\t{answer}\n"
                                for case, time, allocated, reads, written in cases), encoding="utf-8")

    def timed(self, ratio, pairs=10, judged=True, spread=0.0):
        for pair in range(1, pairs + 1):
            sway = 1 + (spread if pair % 2 else -spread)
            self.write(f"time/{pair}-baseline.tsv", ("lookup", 1000.0, 1, 1, 1))
            self.write(f"time/{pair}-candidate.tsv", ("lookup", 1000.0 * ratio * sway, 1, 1, 1))
        (self.out / "time" / "accepted").write_text("".join(f"{pair}\n" for pair in range(1, pairs + 1)))
        if judged:
            (self.out / "time" / "judged").touch()

    def counted(self, before, after):
        for arm, (allocated, reads, written) in (("baseline", before), ("candidate", after)):
            # What a leg does not stand for must not get into the table.
            self.write(f"count/{arm}-allocation.tsv", ("lookup", 1.0, allocated, 77, 77))
            self.write(f"count/{arm}-work.tsv", ("lookup", 1.0, 77 if arm == "baseline" else 78, reads, written))

    def test_equal_sides_hold(self):
        self.timed(1.0)
        self.counted((100, 2, 30), (100, 2, 30))
        text, holds = kit.table(self.out)
        self.assertTrue(holds)
        self.assertIn("Every condition holds.", text)
        self.assertIn("| lookup | 1 us | 1 us | +0.0 % | 0.0 % | unchanged | 100 | 100 | 2.00 | 2.00 | 30 | 30 |", text)

    def test_four_percent_is_the_limit(self):
        self.counted((100, 2, 30), (100, 2, 30))
        for ratio, expected in ((1.039, True), (1.041, False), (0.5, True)):
            with self.subTest(ratio=ratio):
                self.timed(ratio)
                self.assertEqual(expected, kit.table(self.out)[1])

    def test_scatter_is_no_pass(self):
        self.timed(1.0, spread=0.2)
        self.counted((100, 2, 30), (100, 2, 30))
        text, _ = kit.table(self.out)
        self.assertIn("NOT JUDGED, too much scatter: lookup", text)
        self.assertNotIn("Every condition holds.", text)

    def test_one_more_byte_or_page_fails(self):
        self.timed(1.0)
        for after, expected in (((101, 2, 30), "allocates more"), ((100, 2.01, 30), "reads more pages")):
            with self.subTest(after=after):
                self.counted((100, 2, 30), after)
                text, holds = kit.table(self.out)
                self.assertFalse(holds)
                self.assertIn(f"FAILED lookup: {expected}", text)

    def test_fewer_bytes_and_pages_hold(self):
        self.timed(1.0)
        self.counted((100, 2, 30), (1, 1, 1))
        self.assertTrue(kit.table(self.out)[1])

    def test_a_run_that_did_not_end_at_its_stop_gets_no_verdict(self):
        self.timed(2.0, pairs=3, judged=False)
        text, _ = kit.table(self.out)
        self.assertIn("not judged", text)
        self.assertNotIn("Every condition holds.", text)

    def test_only_accepted_pairs_count(self):
        self.timed(1.0)
        self.write("time/11-candidate.tsv", ("lookup", 1e9, 1, 1, 1))
        self.counted((1, 1, 1), (1, 1, 1))
        self.assertIn("10 accepted pairs", kit.table(self.out)[0])
        self.assertTrue(kit.table(self.out)[1])

    def test_different_answers_are_refused(self):
        self.counted((1, 1, 1), (1, 1, 1))
        self.write("count/candidate-work.tsv", ("lookup", 1, 1, 1, 1), answer="6")
        with self.assertRaisesRegex(kit.KitError, "lookup: the two sides give different answers"):
            kit.table(self.out)
        self.assertEqual(1, kit.main([str(self.out)]))

    def test_a_different_store_is_refused(self):
        self.counted((1, 1, 1), (1, 1, 1))
        for arm, answer in (("baseline", 1), ("candidate", 2)):
            with (self.out / "count" / f"{arm}-work.tsv").open("a", encoding="utf-8") as file:
                file.write(f"ANSWER\tcommit\t{answer}\n")
        with self.assertRaisesRegex(kit.KitError, "store after: commit"):
            kit.table(self.out)

    def test_different_cases_are_refused(self):
        self.counted((1, 1, 1), (1, 1, 1))
        self.write("count/candidate-work.tsv", ("range", 1, 1, 1, 1))
        with self.assertRaisesRegex(kit.KitError, "different cases"):
            kit.table(self.out)

    def test_nothing_measured_is_no_pass(self):
        self.assertFalse(kit.table(self.out)[1])

    def test_times_have_units(self):
        for nanoseconds, expected in ((12.34, "12.3 ns"), (1_500, "1.5 us"), (2_345_678, "2.35 ms"), (3e9, "3 s"),
                                      (4e12, "4000 s")):
            self.assertEqual(expected, kit.scaled(nanoseconds))


class RefusalTest(unittest.TestCase):

    def run_kit(self, *arguments):
        return subprocess.run([str(HERE / "packed-gaps-timing.sh"), *arguments], capture_output=True, text=True, check=False)

    def test_without_a_directory_it_explains_itself(self):
        result = self.run_kit()
        self.assertEqual(2, result.returncode)
        self.assertIn("packed-gaps-timing.sh <directory> [stage...]", result.stdout)

    def test_a_directory_in_the_checkout_is_refused(self):
        with tempfile.TemporaryDirectory(dir=HERE) as directory:
            result = self.run_kit(directory)
        self.assertNotEqual(0, result.returncode)
        self.assertIn("outside the checkout", result.stdout + result.stderr)

    def test_an_unknown_stage_is_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            result = self.run_kit(directory, "warm")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("no stage 'warm'", result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
