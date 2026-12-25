#!/usr/bin/env python3
"""Tests of the table old against new. Run: python3 -m unittest test_temporal_aggregate_counts"""

from __future__ import annotations

import contextlib
import io
import tempfile
import unittest
from pathlib import Path

import temporal_aggregate_counts as counts


class TableTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)

    def write(self, operation: str, arm: str, *, allocated: float = 0, chunks: float = 0, stored: float = 0,
              runs: int = 10, perf: str | None = None) -> None:
        line = f"noise\nruns={runs} allocated={allocated} chunks={chunks} heads=1 stored={stored} sink=0f\n"
        (self.directory / f"{operation}-{arm}.out").write_text(line)
        if perf is not None:
            (self.directory / f"{operation}-{arm}-counters.out").write_text(line)
            (self.directory / f"{operation}-{arm}-counters.perf").write_text(perf)

    def table(self) -> tuple[int, str]:
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            status = counts.main([str(self.directory)])
        return status, output.getvalue()

    def test_events_are_summed_over_the_kinds_of_cores_and_divided_by_the_runs(self) -> None:
        perf = ("# started\n\n1000,,cpu_core/instructions/u,5,100.00,,\n"
                "<not counted>,,cpu_atom/instructions/u,0,0.00,,\n50,,cache-misses:u,5,100.00,,\n")
        self.write("day-sums-last-point", "baseline", perf=perf)
        self.write("day-sums-last-point", "candidate", perf=perf.replace("1000", "1500").replace("<not counted>", "30"))
        figures = counts.figures(self.directory, "day-sums-last-point")
        self.assertEqual((100, 153), figures["instructions:u"])
        self.assertEqual((5, 5), figures["cache-misses:u"])
        status, table = self.table()
        self.assertEqual(0, status)
        self.assertRegex(table, r"instructions:u +100\.0 +153\.0 +\+53\.0 %  MORE")

    def test_an_unsupported_event_is_no_zero(self) -> None:
        self.write("day-sums-last-point", "baseline", perf="<not supported>,,instructions:u,0,100.00,,\n")
        self.write("day-sums-last-point", "candidate", perf="1,,instructions:u,0,100.00,,\n")
        with self.assertRaisesRegex(ValueError, "not supported"):
            self.table()

    def test_a_read_that_allocates_or_reads_more_fails(self) -> None:
        for figure in ("allocated", "chunks"):
            with self.subTest(figure):
                self.write("sh1-sums-last-point", "baseline", **{figure: 100})
                self.write("sh1-sums-last-point", "candidate", **{figure: 102})
                status, table = self.table()
                self.assertEqual(1, status)
                self.assertIn(f"FAIL: a read does more than the baseline: sh1-sums-last-point: {figure} 100.0 -> 102.0", table)

    def test_a_query_may_allocate_differently_but_not_read_more(self) -> None:
        self.write("sh1-q4", "baseline", allocated=1000, chunks=4)
        self.write("sh1-q4", "candidate", allocated=1010, chunks=4)
        self.assertEqual(0, self.table()[0])
        self.write("sh1-q4", "candidate", allocated=1000, chunks=5)
        self.assertEqual(1, self.table()[0])

    def test_a_commit_that_allocates_or_stores_more_is_marked(self) -> None:
        self.write("commit-20000-1", "baseline", allocated=100, stored=100)
        self.write("commit-20000-1", "candidate", allocated=110, stored=101)
        status, table = self.table()
        self.assertEqual(0, status)
        self.assertRegex(table, r"allocated .*\+10\.0 %  MORE")
        self.assertRegex(table, r"stored .*\+1\.0 %\n")

    def test_cold_reads_have_their_own_line_and_are_marked(self) -> None:
        for arm, cold in (("baseline", 1000), ("candidate", 1100)):
            self.write("day-sums-last-point", arm)
            with (self.directory / f"day-sums-last-point-{arm}.out").open("a") as file:
                file.write(f"coldbytes={cold} coldreads=3.00\n")
        status, table = self.table()
        self.assertEqual(0, status)
        self.assertRegex(table, r"coldbytes +1,000\.0 +1,100\.0 +\+10\.0 %  MORE")
        self.assertRegex(table, r"coldreads +3\.0 +3\.0 +=\n")

    def test_an_empty_directory_is_no_success(self) -> None:
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(2, self.table()[0])


if __name__ == "__main__":
    unittest.main()
