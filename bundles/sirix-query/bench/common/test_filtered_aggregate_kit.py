#!/usr/bin/env python3
"""The stages of filtered-aggregate-kit.sh, driven with a stub engine (CONV-302, CONV-303).

Nothing here is timed, built or stored: the stub writes the result files the real benchmark writes.
"""

from __future__ import annotations

import textwrap
import unittest

from test_kit_recording import BENCH, COMMIT_A, COMMIT_B, KitTestCase, executable

KIT = BENCH.parents[1] / "sirix-benchmarks" / "scripts" / "filtered-aggregate-kit.sh"

# As `java`: `-jar <arm>.jar` writes one JMH result, `-cp <arm>.jar` prints one counted query.
STUB_JAVA = textwrap.dedent(
    """\
    #!/usr/bin/env python3
    import json
    import os
    import sys
    from pathlib import Path
    arguments = sys.argv[1:]
    if arguments == ["-version"]:
        sys.exit(0)
    jar = Path(arguments[arguments.index("-jar" if "-jar" in arguments else "-cp") + 1])
    arm = jar.stem
    with open(jar.with_name("calls.txt"), "a") as calls:
        calls.write(arm + "\\n")
    if os.environ.get("STUB_FAIL") == arm:
        sys.exit("stub engine: failing on request")
    if "-jar" not in arguments:
        print("Using incubator modules")
        records, values, query = arguments[-3:]
        query = os.environ.get("STUB_QUERY_" + arm, query)
        print("\\t".join([records, values, query, "warm", "120" if arm == "baseline" else "100", "7", "900"]))
        sys.exit(0)
    out = Path(arguments[arguments.index("-rff") + 1])
    pair = int(out.name.split("-")[0])
    score = 100.0 + pair % 3 * 0.1
    if arm == "candidate":
        score *= float(os.environ.get("STUB_FACTOR", "1"))
    out.write_text(json.dumps([{
        "benchmark": "io.sirix.benchmark.FilteredNumberAggregateBenchmark.aggregate", "mode": "avgt", "forks": 1,
        "params": {"query": "sum50", "values": "small", "state": "warm", "records": "1000", "threads": "1"},
        "primaryMetric": {"score": score, "scoreUnit": "us/op", "rawData": [[score]]}}]))
    """
)


class FilteredAggregateKitTest(KitTestCase):

    def setUp(self) -> None:
        super().setUp()
        self.out = self.base / "out"
        self.out.mkdir()
        for arm, commit in (("baseline", COMMIT_A), ("candidate", COMMIT_B)):
            (self.out / f"{arm}.jar").write_bytes(b"jar")
            (self.out / f"{arm}.commit").write_text(commit + "\n", encoding="utf-8")
        home = self.base / "jdk"
        (home / "bin").mkdir(parents=True)
        executable(home / "bin" / "java", STUB_JAVA)
        self.environment["JAVA_HOME"] = str(home)

    def kit(self, stage: str, *, ledger: bool = False, **environment: str):
        return self.run_kit(["bash", str(KIT), stage, str(self.out)], ledger=ledger, **environment)

    def calls(self) -> list[str]:
        return (self.out / "calls.txt").read_text(encoding="utf-8").split()

    def test_the_count_stage_puts_both_arms_on_one_line(self) -> None:
        completed = self.kit("count", COUNT_RECORDS="100 20000", COUNT_VALUES="wide", COUNT_QUERIES="sum0 min50")
        self.assertEqual(0, completed.returncode, completed.stderr)
        table = [line.split("\t") for line in (self.out / "count.tsv").read_text(encoding="utf-8").splitlines()]
        self.assertEqual(["bytes baseline", "bytes candidate"], table[0][4:6])
        self.assertEqual(
            [
                [records, "wide", query, "warm", "120", "100", "7", "7", "900", "900"]
                for records in ("100", "20000")
                for query in ("sum0", "min50")
            ],
            table[1:],
        )

    def test_counts_of_different_queries_are_not_compared(self) -> None:
        completed = self.kit("count", STUB_QUERY_candidate="sum1", COUNT_QUERIES="sum0")
        self.assertNotEqual(0, completed.returncode)
        self.assertIn("different queries", completed.stderr)

    def test_a_failing_arm_fails_the_count_stage(self) -> None:
        completed = self.kit("count", STUB_FAIL="candidate", COUNT_QUERIES="sum0")
        self.assertNotEqual(0, completed.returncode)
        self.assertIn("counting candidate", completed.stderr + completed.stdout)

    def test_the_order_of_the_arms_alternates(self) -> None:
        completed = self.kit("time", PAIRS="3")
        self.assertEqual(0, completed.returncode, completed.stderr + completed.stdout)
        self.assertEqual(["baseline", "candidate", "candidate", "baseline", "baseline", "candidate"], self.calls())

    def test_every_process_is_recorded_and_judged(self) -> None:
        for factor, verdict in (("0.8", 0), ("1.3", 1)):
            with self.subTest(factor=factor):
                self.out.joinpath("calls.txt").unlink(missing_ok=True)
                self.ledger.unlink(missing_ok=True)
                self.remove_run()
                completed = self.kit("time", ledger=True, SIRIX_BENCH_TIER="gate", STUB_FACTOR=factor)
                self.assertEqual(0, completed.returncode, completed.stderr + completed.stdout)
                rows = self.rows()
                self.assertEqual({"filtered-aggregate"}, {row["kit"] for row in rows if row["kind"] == "run"})
                measured = [row for row in rows if row["kind"] == "measurement"]
                self.assertEqual(self.calls(), [row["arm"] for row in measured])
                self.assertEqual(COMMIT_B, rows[0]["arms"]["candidate"]["commit"])
                judged = self.kit("judge", ledger=True)
                self.assertEqual(verdict, judged.returncode, judged.stderr + judged.stdout)

    def remove_run(self) -> None:
        for directory in ("run", "pairs"):
            path = self.out / directory
            if path.exists():
                for file in path.iterdir():
                    file.unlink()
                path.rmdir()

    def test_a_run_is_measured_once(self) -> None:
        self.assertEqual(0, self.kit("time", PAIRS="1").returncode)
        again = self.kit("time", PAIRS="1")
        self.assertNotEqual(0, again.returncode)
        self.assertEqual(["baseline", "candidate"], self.calls())

    def test_a_run_the_ledger_refused_can_be_started_again(self) -> None:
        entry = self.conditions.read_text(encoding="utf-8")
        self.conditions.write_text("", encoding="utf-8")
        self.assertNotEqual(0, self.kit("time", ledger=True, PAIRS="1").returncode)
        self.assertFalse((self.out / "calls.txt").exists())
        self.conditions.write_text(entry, encoding="utf-8")
        completed = self.kit("time", ledger=True, PAIRS="1")
        self.assertEqual(0, completed.returncode, completed.stderr + completed.stdout)

    def test_a_stage_says_which_stage_it_needs(self) -> None:
        (self.out / "candidate.jar").unlink()
        for stage in ("count", "time"):
            completed = self.kit(stage)
            self.assertNotEqual(0, completed.returncode)
            self.assertIn("run the build stage", completed.stderr + completed.stdout)
        completed = self.kit("judge", ledger=True)
        self.assertNotEqual(0, completed.returncode)
        self.assertIn("run the time stage", completed.stderr + completed.stdout)


if __name__ == "__main__":
    unittest.main()
