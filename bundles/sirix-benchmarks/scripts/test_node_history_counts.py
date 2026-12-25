#!/usr/bin/env python3
"""Tests of node_history_counts.py and of the refusals of node-history-timing.sh."""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import node_history_counts as counts  # noqa: E402

KIT = HERE / "node-history-timing.sh"


class PerfReportTest(unittest.TestCase):

    def test_events_lose_their_mode(self):
        report = "# started on Fri\n\n1200,,instructions:u,100,100.00,,\n7,,cache-misses:u,100,100.00,,\n"
        self.assertEqual({"instructions": 1200.0, "cache-misses": 7.0}, counts.perf_counts(report))

    def test_the_two_kinds_of_cores_are_added(self):
        report = ("100,,cpu_core/instructions/u,9,90.00,,\n20,,cpu_atom/instructions/u,1,10.00,,\n"
                  "<not counted>,,cpu_atom/cycles/u,0,0.00,,\n50,,cpu_core/cycles/u,9,100.00,,\n")
        self.assertEqual({"instructions": 120.0, "cycles": 50.0}, counts.perf_counts(report))

    def test_a_missing_counter_is_no_zero(self):
        for report in ("<not supported>,,instructions:u,0,100.00,,\n", "", "<not counted>,,cycles:u,0,0,,\n"):
            with self.subTest(report), self.assertRaises(counts.CountError):
                counts.perf_counts(report)


class AllocationLegTest(unittest.TestCase):

    def check(self, **changes):
        result = {"benchmark": "pointRead", "warmupIterations": 3, "warmupBatchSize": 100000,
                  "measurementBatchSize": 100000} | changes
        with tempfile.TemporaryDirectory() as name:
            path = Path(name, "alloc.json")
            path.write_text(json.dumps([result]))
            return list(counts.check_leg(path))

    def test_a_leg_with_a_warm_up_as_long_as_the_measurement_is_taken(self):
        self.assertEqual([], self.check())

    def test_a_leg_that_only_seems_to_warm_up_is_refused(self):
        # What `-bs 100000 -wi 3` without `-wbs` runs: three single operations.
        for changes in ({"warmupBatchSize": 1}, {"warmupIterations": 0}):
            with self.subTest(changes), self.assertRaisesRegex(counts.CountError, "-wbs"):
                self.check(**changes)

    def test_an_empty_leg_is_refused(self):
        with tempfile.TemporaryDirectory() as name:
            path = Path(name, "alloc.json")
            path.write_text("[]")
            self.assertEqual(2, counts.main(["--leg", str(path)]))


class CountTableTest(unittest.TestCase):

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.directory = Path(self.temporary.name)

    def process(self, stem, instructions, allocated=0, grown=0, operations=10, compiled=0):
        (self.directory / f"{stem}.perf").write_text(f"{instructions},,instructions:u,1,100.00,,\n")
        (self.directory / f"{stem}.txt").write_text(
            f"counted operations={operations} allocated={allocated} grown={grown} "
            f"compiled={compiled} warmups=1\n")

    def rows(self):
        return list(counts.count_table(self.directory))[1:]

    def test_counts_are_medians_per_operation(self):
        for round_number, (old, new) in enumerate([(1000, 900), (1010, 905), (5000, 910)]):
            self.process(f"commitOne.MIXED.{round_number}.baseline", old, allocated=80, grown=500)
            self.process(f"commitOne.MIXED.{round_number}.candidate", new, allocated=80, grown=400)
        rows = [row.split() for row in self.rows()]
        self.assertEqual(["commitOne", "MIXED", "instructions", "101.0", "90.5", "-10.4", "%"], rows[0][:7])
        self.assertEqual(["allocated", "bytes", "8", "8", "+0.0"], rows[1][2:7])
        self.assertEqual(["stored", "bytes", "50", "40", "-20.0"], rows[2][2:7])

    def test_more_work_than_the_spread_is_marked(self):
        for round_number, (old, new) in enumerate([(1000, 1015), (1010, 1025), (1005, 1020)]):
            self.process(f"pointRead.MIXED.{round_number}.baseline", old)
            self.process(f"pointRead.MIXED.{round_number}.candidate", new)
            self.process(f"rangeRead.MIXED.{round_number}.baseline", old)
            self.process(f"rangeRead.MIXED.{round_number}.candidate", new - 6)
        marked = {row.split()[0]: row.endswith("MORE") for row in self.rows() if "instructions" in row}
        self.assertEqual({"pointRead": True, "rangeRead": False}, marked)

    def test_the_mark_names_jit_compilation_that_was_counted(self):
        self.process("countAll.MIXED.1.baseline", 1000, compiled=3)
        self.process("countAll.MIXED.1.candidate", 2000, compiled=12)
        self.assertTrue(self.rows()[0].endswith("  MORE (12 ms of JIT)"))

    def test_one_arm_alone_is_refused(self):
        self.process("pointRead.MIXED.1.baseline", 10)
        self.assertEqual(2, counts.main([str(self.directory)]))

    def test_nothing_counted_is_refused(self):
        self.assertEqual(2, counts.main([str(self.directory)]))


class PairTableTest(unittest.TestCase):

    def test_medians_of_the_pairs_and_the_allocation_legs(self):
        with tempfile.TemporaryDirectory() as name:
            directory = Path(name)
            for arm, factor in ((counts.BASELINE, 1), (counts.CANDIDATE, 2)):
                for pair, score in ((1, 10), (2, 30), (11, 20)):
                    self.write(directory / f"{pair}-{arm}.json", score * factor)
                self.write(directory / f"1-{arm}-read.json", 99)  # a part that is already merged
                self.write(directory / f"alloc-{arm}.json", 1, allocated=4800 * factor)
            rows = [row.split() for row in counts.pair_table(directory)][2:]
        self.assertEqual([["pointRead", "LAST", "MIXED", "[B/op]", "48.00", "96.00", "+100.0", "%"],
                          ["pointRead", "LAST", "MIXED", "[ns/op]", "20.00", "40.00", "+100.0", "%"]], rows)

    @staticmethod
    def write(path, score, allocated=None):
        result = {"benchmark": "io.sirix.benchmark.NodeHistoryBenchmark.pointRead", "measurementBatchSize": 100,
                  "params": {"shape": "MIXED", "revision": "LAST", "size": "9", "versioning": "FULL"},
                  "primaryMetric": {"score": score, "scoreUnit": "ns/op"}}
        if allocated:
            result["secondaryMetrics"] = {"gc.alloc.rate.norm": {"score": allocated}}
        path.write_text(json.dumps([result]))


class KitRefusalTest(unittest.TestCase):
    """The kit stops before it writes or builds anything."""

    def run_kit(self, *arguments, **environment):
        return subprocess.run([str(KIT), *arguments], capture_output=True, text=True, check=False,
                              env={**os.environ, **environment})

    def setUp(self):
        self.head = subprocess.run(["git", "-C", str(HERE), "rev-parse", "HEAD"], capture_output=True, text=True,
                                   check=True).stdout.strip()

    def test_a_shortened_or_unknown_commit(self):
        with tempfile.TemporaryDirectory() as name:
            for commit, reason in ((self.head[:9], "no full commit SHA"), ("0" * 40, "has no commit")):
                run = self.run_kit(commit, self.head, f"{name}/out")
                self.assertEqual(1, run.returncode)
                self.assertIn(reason, run.stderr)
            self.assertFalse(Path(name, "out").exists())

    def test_an_unknown_stage(self):
        with tempfile.TemporaryDirectory() as name:
            run = self.run_kit(self.head, self.head, f"{name}/out", "warmup")
            self.assertEqual(1, run.returncode)
            self.assertIn("there is no stage 'warmup'", run.stderr)

    def test_too_little_memory(self):
        with tempfile.TemporaryDirectory() as name:
            out = Path(name, "out")
            out.mkdir()
            for arm in ("baseline", "candidate"):
                (out / f"{arm}.jar").touch()
                (out / f"{arm}.commit").write_text(f"{self.head} {self.head}\n")
            run = self.run_kit(self.head, self.head, str(out), "stores", HEAP="900000g")
            self.assertEqual(1, run.returncode)
            self.assertIn("MB of memory", run.stderr)
            self.assertIn("lower HEAP", run.stderr)
            # The ledger is a file, and only its own tool makes it.
            self.assertFalse(Path(out, "ledger.jsonl").exists())

    def test_too_few_arguments_print_the_header(self):
        run = self.run_kit()
        self.assertEqual(2, run.returncode)
        self.assertIn("node-history-timing.sh <baseline commit>", run.stdout)


if __name__ == "__main__":
    unittest.main()
