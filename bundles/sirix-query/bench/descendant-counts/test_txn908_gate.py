#!/usr/bin/env python3
"""Tests of the TXN-908 gate definition, written from the specification before the implementation.

They time nothing and start no JVM: they check that the plan enumerates exactly TXN-908's cases, that it
uses CONV-302's floor and pair limits, that benchmark 2's corpus is at least eight storage-epoch bounds,
that the commands carry the arm and the allocation-leg settings bench_ledger.py demands, that the Java
benchmark declares the same benchmarks and parameters, and that the acceptance maps verdicts to
accepted, refused and rerun as TXN-908 states.
"""

from __future__ import annotations

import contextlib
import io
import json
import math
import re
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "common"))

import timed_gate  # noqa: E402
import txn908_gate  # noqa: E402
from timed_gate import GateError  # noqa: E402

BENCHMARK_SOURCE = (HERE.parents[2] / "sirix-benchmarks" / "src" / "jmh" / "java" / "io" / "sirix" / "benchmark"
                    / "DescendantCountWriteBenchmark.java")


def verdict(case: txn908_gate.Case, name: str, delta: int = 0, allocation: bool = True) -> dict:
    return {
        "benchmark": case.name,
        "params": case.params,
        "metric": "us_per_op",
        "verdict": name,
        "allocation": {"baseline_bytes": 100, "candidate_bytes": 100 + delta, "delta_bytes": delta,
                       "pass": delta <= 0} if allocation else None,
    }


def passing() -> list[dict]:
    return [verdict(case, timed_gate.IMPROVEMENT if case.variant == txn908_gate.ROLLING else timed_gate.UNCHANGED)
            for case in txn908_gate.cases()]


class PlanTest(unittest.TestCase):

    def test_cases_are_exactly_the_txn908_benchmarks(self):
        expected = set()
        for model in ("JSON", "XML"):
            for benchmark in ("singleInsertCommit", "deleteScalarCommit", "deleteSubtreeCommit"):
                for variant in ("default", "countsOff"):
                    expected.add((f"DescendantCountWriteBenchmark.{benchmark}", model, variant))
            for variant in ("default", "countsOff", "rolling"):
                expected.add(("DescendantCountWriteBenchmark.bulkImport", model, variant))
        actual = [(case.name, case.model, case.variant) for case in txn908_gate.cases()]
        self.assertEqual(len(actual), len(set(actual)), "no case is judged twice")
        self.assertEqual(expected, set(actual))

    def test_only_the_rolling_import_must_improve(self):
        for case in txn908_gate.cases():
            if case.variant == txn908_gate.ROLLING:
                self.assertEqual(case.benchmark, txn908_gate.BULK_IMPORT)
                self.assertEqual({timed_gate.IMPROVEMENT}, set(case.accepted))
            else:
                self.assertEqual({timed_gate.UNCHANGED, timed_gate.IMPROVEMENT}, set(case.accepted))

    def test_the_plan_uses_conv302_floor_and_pair_limits(self):
        document = txn908_gate.plan()
        self.assertAlmostEqual(4.0, document["floor_percent"], places=9)
        self.assertEqual(math.log(1.04), timed_gate.FLOOR)
        self.assertEqual((10, 20), (document["min_pairs"], document["max_pairs"]))
        self.assertEqual("gate", document["tier"])
        self.assertEqual(sorted({case.name for case in txn908_gate.cases()}), document["judged_benchmarks"])
        self.assertEqual(len(txn908_gate.cases()), len(document["cases"]))

    def test_the_import_corpus_fills_at_least_eight_epoch_bounds(self):
        bound = txn908_gate.epoch_bound_pages()
        self.assertEqual(512, bound, "256 MiB / 8 in 64 KiB frames")
        self.assertGreaterEqual(txn908_gate.import_pages(), 8 * bound)
        self.assertEqual(16, txn908_gate.epoch_bound_pages(1024 * 1024), "the bound has a floor of 16 pages")

    def test_timed_processes_carry_the_arm_and_no_profiler(self):
        for arm in ("baseline", "candidate"):
            command = txn908_gate.timed_command("x.jar", arm)
            self.assertEqual(["-f", "1"], command[command.index("-f"):command.index("-f") + 2])
            self.assertNotIn("-prof", command)
            self.assertIn(f"-Dsirix.bench.txn908.arm={arm}", command[command.index("-jvmArgsAppend") + 1])
        with self.assertRaises(GateError):
            txn908_gate.timed_command("x.jar", "head")

    def test_allocation_legs_meet_bench_ledgers_settings_for_every_benchmark(self):
        for arm in ("baseline", "candidate"):
            commands = txn908_gate.allocation_commands("x.jar", arm)
            self.assertEqual(len(txn908_gate.BENCHMARK_METHODS), len(commands))
            for command in commands:
                flags = command[command.index("-jvmArgsAppend") + 1].split()
                for flag in ("-XX:+UseEpsilonGC", "-XX:-DoEscapeAnalysis", "-XX:-UseJVMCICompiler",
                             f"-Dsirix.bench.txn908.arm={arm}"):
                    self.assertIn(flag, flags)
                self.assertEqual(["-bm", "ss", "-bs", "1"], command[command.index("-bm"):command.index("-bm") + 4])
                self.assertIn("gc", command[command.index("-prof") + 1])
                self.assertEqual("1", command[command.index("-f") + 1])

    def test_the_java_benchmark_declares_the_planned_benchmarks_and_parameters(self):
        source = BENCHMARK_SOURCE.read_text(encoding="utf-8")
        for method in txn908_gate.BENCHMARK_METHODS:
            self.assertRegex(source, r"@Benchmark\s+(?:@\w+(?:\([^)]*\))?\s+)*public void " + method + r"\(")
        self.assertIn(f'ARM_PROPERTY = "{txn908_gate.ARM_PROPERTY}"', source)
        self.assertIn(f"IMPORT_ITEMS = {txn908_gate.IMPORT_ITEMS:_}", source)
        self.assertIn('"-Dsirix.allocator.maxSize=256M"', source)
        params = re.findall(r"@Param\(\{([^}]*)\}\)", source)
        self.assertIn('"JSON", "XML"', params)
        self.assertIn("DEFAULT, COUNTS_OFF", params)
        self.assertIn("DEFAULT, COUNTS_OFF, ROLLING", params)
        for constant, value in (("DEFAULT", "default"), ("COUNTS_OFF", "countsOff"), ("ROLLING", "rolling")):
            self.assertIn(f'static final String {constant} = "{value}";', source)

    def test_the_plan_command_prints_json(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(0, txn908_gate.main(["plan"]))
        document = json.loads(out.getvalue())
        self.assertEqual("TXN-908", document["requirement"])
        self.assertIn("candidate", document["commands"])


class AcceptanceTest(unittest.TestCase):

    def test_no_regression_and_an_improved_rolling_import_is_accepted(self):
        result = txn908_gate.accept(passing())
        self.assertEqual("accepted", result.outcome)
        self.assertEqual(0, result.exit_status)

    def test_improvements_everywhere_are_accepted(self):
        rows = [verdict(case, timed_gate.IMPROVEMENT) for case in txn908_gate.cases()]
        self.assertEqual("accepted", txn908_gate.accept(rows).outcome)

    def test_a_rolling_import_that_does_not_improve_is_refused(self):
        rows = passing()
        for row in rows:
            if row["params"]["variant"] == "rolling" and row["params"]["model"] == "XML":
                row["verdict"] = timed_gate.UNCHANGED
        result = txn908_gate.accept(rows)
        self.assertEqual("refused", result.outcome)
        self.assertEqual(1, result.exit_status)

    def test_a_regression_in_any_case_is_refused(self):
        for index, case in enumerate(txn908_gate.cases()):
            rows = passing()
            rows[index]["verdict"] = timed_gate.REGRESSION
            with self.subTest(case=case.label):
                result = txn908_gate.accept(rows)
                self.assertEqual("refused", result.outcome)
                reconsider = any("Q1 B" in line for line in result.lines)
                self.assertEqual(case.benchmark != txn908_gate.BULK_IMPORT, reconsider)

    def test_the_counts_off_arm_is_judged_like_the_defaults(self):
        rows = passing()
        for row in rows:
            if row["params"]["variant"] == "countsOff" and row["benchmark"].endswith("deleteSubtreeCommit"):
                row["verdict"] = timed_gate.REGRESSION
        self.assertEqual("refused", txn908_gate.accept(rows).outcome)

    def test_an_unstable_case_is_not_acceptance(self):
        rows = passing()
        rows[0]["verdict"] = timed_gate.UNSTABLE
        result = txn908_gate.accept(rows)
        self.assertEqual("rerun", result.outcome)
        self.assertEqual(3, result.exit_status)

    def test_a_refusal_outranks_an_unstable_case(self):
        rows = passing()
        rows[0]["verdict"] = timed_gate.UNSTABLE
        rows[1]["verdict"] = timed_gate.REGRESSION
        self.assertEqual("refused", txn908_gate.accept(rows).outcome)

    def test_an_unstable_case_with_a_failed_allocation_check_is_refused(self):
        rows = passing()
        rows[0] = verdict(txn908_gate.cases()[0], timed_gate.UNSTABLE, delta=8)
        self.assertEqual("refused", txn908_gate.accept(rows).outcome)

    def test_a_failed_allocation_check_is_refused(self):
        rows = passing()
        rows[2] = verdict(txn908_gate.cases()[2], timed_gate.UNCHANGED, delta=1)
        self.assertEqual("refused", txn908_gate.accept(rows).outcome)

    def test_a_case_without_an_allocation_check_is_refused(self):
        rows = passing()
        rows[3] = verdict(txn908_gate.cases()[3], timed_gate.UNCHANGED, allocation=False)
        self.assertEqual("refused", txn908_gate.accept(rows).outcome)

    def test_a_missing_case_is_invalid(self):
        with self.assertRaisesRegex(GateError, "no verdict for"):
            txn908_gate.accept(passing()[1:])

    def test_a_case_outside_the_plan_is_invalid(self):
        rows = passing()
        rows.append({**rows[0], "params": {"model": "JSON", "variant": "rolling"}})
        with self.assertRaisesRegex(GateError, "is not a case"):
            txn908_gate.accept(rows)

    def test_a_case_judged_twice_is_invalid(self):
        rows = passing()
        rows.append(dict(rows[0]))
        with self.assertRaisesRegex(GateError, "two verdicts"):
            txn908_gate.accept(rows)

    def test_timed_gate_verdicts_of_a_synthetic_run_join_the_plan(self):
        # Ten quiet pairs per case; the rolling import's candidate is 20% faster. The series names and
        # parameters are those bench_ledger.py records for the JMH benchmark, so the join is exact.
        quiet = [0.004, -0.003, 0.001, -0.002, 0.0, 0.003, -0.004, 0.002, -0.001, 0.0]
        rows = []
        for case in txn908_gate.cases():
            factor = 0.8 if case.variant == txn908_gate.ROLLING else 1.0
            for pair, ratio in enumerate(quiet, start=1):
                for arm, value in (("baseline", 1000.0), ("candidate", 1000.0 * factor * math.exp(ratio))):
                    rows.append({"benchmark": case.name, "params": case.params, "metric": "us_per_op",
                                 "unit": "us/op", "arm": arm, "pair": pair, "value": value})
            for arm in ("baseline", "candidate"):
                rows.append({"benchmark": case.name, "params": case.params, "metric": timed_gate.ALLOCATION_METRIC,
                             "unit": "B/op", "arm": arm, "value": 4096.0})
        judgement = timed_gate.judge(rows, benchmarks=txn908_gate.plan()["judged_benchmarks"])
        self.assertEqual("accepted", txn908_gate.accept(judgement.verdicts).outcome)

    def test_accept_reads_verdict_rows_and_returns_the_exit_status(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "verdicts.jsonl"
            rows = passing()
            rows[0]["verdict"] = timed_gate.REGRESSION
            path.write_text("".join(json.dumps({"schema": 1, "kind": "verdict", **row}) + "\n" for row in rows),
                            encoding="utf-8")
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(1, txn908_gate.main(["accept", "--verdicts", str(path)]))
            path.write_text("not json\n", encoding="utf-8")
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(2, txn908_gate.main(["accept", "--verdicts", str(path)]))


if __name__ == "__main__":
    unittest.main()
