import io
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout

import row_form_updates as updates


def line(pair, arm, median, late=900, case="NUMBER", changes=1, state="first"):
    return (f"{pair} {arm} ORDERS @L SLIDING_SNAPSHOT {case} {changes} {state} median {median} us, "
            f"99th percentile {late} us, 100 commits\n")


def rounds(baseline, candidate, **rest):
    return [line(i, "baseline", value, **rest) for i, value in enumerate(baseline, 1)] \
        + [line(i, "candidate", value, **rest) for i, value in enumerate(candidate, 1)]


def medians(lines):
    return [row for row in updates.table(updates.read(lines)) if "| median |" in row]


def run(lines):
    with tempfile.TemporaryDirectory() as directory:
        name = os.path.join(directory, "latency.txt")
        with open(name, "w", encoding="utf-8") as out:
            out.writelines(lines)
        text = io.StringIO()
        with redirect_stdout(text), redirect_stderr(io.StringIO()):
            return updates.main(["", name]), text.getvalue()


class RowFormUpdatesTest(unittest.TestCase):

    def test_an_arm_is_better_or_worse_only_if_no_round_disagrees(self):
        for candidate, expected in (([70, 71, 72, 99], "better"), ([70, 71, 72, 100], "unclear"),
                                    ([104, 105, 106, 107], "worse"), ([103, 105, 106, 107], "unclear")):
            self.assertTrue(medians(rounds([100, 101, 102, 103], candidate))[0].endswith(f"| 4 | {expected} |"), candidate)

    def test_three_rounds_give_no_verdict(self):
        self.assertIn("| 3 | too few rounds |", medians(rounds([100] * 3, [50] * 3))[0])

    def test_the_ratio_is_that_of_the_medians_and_the_dearest_comes_first(self):
        rows = medians(rounds([100, 200, 300, 400], [50, 100, 150, 200], case="TEXT")
                       + rounds([10, 10, 10, 10], [12, 12, 12, 12], case="TYPE"))
        self.assertEqual("| ORDERS | SLIDING_SNAPSHOT | TYPE | 1 | first | median | 10 | 12 | 1.20 | 4 | worse |", rows[0])
        self.assertEqual("| ORDERS | SLIDING_SNAPSHOT | TEXT | 1 | first | median | 250 | 125 | 0.50 | 4 | unclear |", rows[1])

    def test_a_round_that_one_arm_lacks_is_left_out(self):
        self.assertIn("| 100 | 50 | 0.50 | 4 |", medians(rounds([100, 100, 100, 100, 9000], [50] * 4))[0])
        with self.assertRaisesRegex(ValueError, "no round has both arms"):
            medians([line(1, "baseline", 1), line(2, "candidate", 1)])

    def test_the_percentile_is_judged_as_well(self):
        lines = rounds([100] * 4, [50] * 4, late=900)
        self.assertEqual(2, len(list(updates.table(updates.read(lines)))) - 2)
        self.assertEqual(0, run(lines)[0])

    def test_something_else_in_the_file_or_a_round_twice_is_refused(self):
        with self.assertRaisesRegex(ValueError, "line 1 is no result"):
            updates.read(["1 baseline ORDERS Exception\n"])
        with self.assertRaisesRegex(ValueError, "line 2 repeats a round"):
            updates.read([line(1, "baseline", 1), line(1, "baseline", 2)])

    def test_the_exit_code_says_whether_anything_is_worse(self):
        self.assertEqual(0, run(rounds([100] * 4, [100] * 4))[0])
        status, text = run(rounds([100] * 4, [101] * 4))
        self.assertEqual(1, status)
        self.assertIn("| 1.01 | 4 | worse |", text)
        self.assertEqual(1, run([])[0])


if __name__ == "__main__":
    unittest.main()
