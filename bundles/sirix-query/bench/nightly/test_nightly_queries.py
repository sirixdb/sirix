#!/usr/bin/env python3
"""Behaviour tests of the nightly query legs (nightly_queries.py, CONV-305 Query legs): the manifest entry,
the runner's command line, the probe, the ledger rows, the answer check against the committed references
and the preparation of the stores."""

from __future__ import annotations

import contextlib
import copy
import hashlib
import io
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any, Sequence
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import nightly_queries  # noqa: E402
from nightly_queries import QueryError  # noqa: E402

GROUPS = ("queries",)
JSONBENCH = {
    "group": "queries", "benchmark": "JsonBench.query", "kit": "jsonbench", "params": {"tier": "1m"}, "source": "1m",
    "reference": "jsonbench-1m", "queries": [1, 2, 3, 4, 5], "tries": 5, "threads": 4, "heap": "4g",
}  # fmt: skip
CLICKBENCH = {
    "group": "queries", "benchmark": "ClickBench.query", "kit": "clickbench", "params": {"dataset": "synthetic-1m-seed42"},
    "source": "generate:1000000:42", "reference": "clickbench-synthetic-1m", "queries": [0, 2, 4, 7, 12, 15, 20, 23, 29, 36],
    "tries": 5, "threads": 4, "heap": "4g",
}  # fmt: skip
REFERENCES = nightly_queries.REFERENCES


def entry(raw: dict[str, Any] | None = None, **changes: Any) -> nightly_queries.QueryEntry:
    document = copy.deepcopy(raw or JSONBENCH)
    document.update(changes)
    return nightly_queries.parse_entry(document, GROUPS)


def probe_line(query: int, attempt: int, wall: int = 1_000_000, cpu: int = 3_000_000, alloc: int = 4096) -> str:
    return json.dumps({"query": query, "try": attempt, "wall_ns": wall, "cpu_ns": cpu, "alloc_bytes": alloc})


def jsonbench_answer(index: int) -> str:
    """A correct dump of a JSONBench query, written from the committed reference the way the runner writes it."""
    rows = []
    for line in (REFERENCES / "jsonbench-1m" / f"q{index}.tsv").read_text(encoding="utf-8").splitlines():
        cells = line.split("\t")
        rows.append(json.dumps([cells[0], *(int(cell) for cell in cells[1:])]))
    return "".join(row + "\n" for row in rows)


class EntryTest(unittest.TestCase):

    def test_the_shipped_legs_parse_and_name_one_series_per_query_and_metric(self) -> None:
        jsonbench, clickbench = entry(), entry(CLICKBENCH)
        self.assertEqual((1, 2, 3, 4, 5), jsonbench.queries)
        self.assertEqual(15, jsonbench.series)
        self.assertEqual(30, clickbench.series)
        self.assertEqual({"tier": "1m", "query": "q3", "threads": "4"}, jsonbench.series_params(3))
        # ClickBench's queries keep the kit's zero-based two-digit names (bench_ledger.clickbench_rows).
        self.assertEqual({"dataset": "synthetic-1m-seed42", "query": "q07", "threads": "4"}, clickbench.series_params(7))
        self.assertEqual("io.sirix.query.bench.jsonbench.JsonBenchRunMain", jsonbench.main_class)
        self.assertEqual("io.sirix.query.bench.clickbench.ClickBenchRunMain", clickbench.main_class)

    def test_every_field_is_checked_before_anything_reaches_a_command_line(self) -> None:
        cases = {
            "not an object": [],
            "benchmark name": {**JSONBENCH, "benchmark": "Json Bench.query; rm"},
            "unknown kit": {**JSONBENCH, "kit": "tpch"},
            "no params": {**JSONBENCH, "params": {}},
            "params not plain": {**JSONBENCH, "params": {"tier": "1m; rm"}},
            "param name not plain": {**JSONBENCH, "params": {"ti er": "1m"}},
            "params name the query": {**JSONBENCH, "params": {"tier": "1m", "query": "q1"}},
            "params name the threads": {**JSONBENCH, "params": {"tier": "1m", "threads": "4"}},
            "no queries": {**JSONBENCH, "queries": []},
            "query out of range": {**JSONBENCH, "queries": [0]},
            "query above range": {**JSONBENCH, "queries": [6]},
            "clickbench query out of range": {**CLICKBENCH, "queries": [43]},
            "repeated query": {**JSONBENCH, "queries": [1, 1]},
            "query is a number": {**JSONBENCH, "queries": ["1"]},
            "boolean is not a query": {**JSONBENCH, "queries": [True]},
            "one try has no later try": {**JSONBENCH, "tries": 1},
            "tries are a number": {**JSONBENCH, "tries": "5"},
            "boolean is not a count": {**JSONBENCH, "tries": True},
            "no threads": {**JSONBENCH, "threads": 0},
            "boolean threads": {**JSONBENCH, "threads": True},
            "heap": {**JSONBENCH, "heap": "4 g"},
            "jsonbench source is a tier": {**JSONBENCH, "source": "generate:10:1"},
            "a tier without a pinned corpus": {**JSONBENCH, "source": "10m"},
            "clickbench source is the generator": {**CLICKBENCH, "source": "1m"},
            "generator without a seed": {**CLICKBENCH, "source": "generate:1000000"},
            "reference is a directory name": {**JSONBENCH, "reference": "../jsonbench-1m"},
            "group": {**JSONBENCH, "group": "writes"},
        }
        for label, document in cases.items():
            with self.subTest(label), self.assertRaises(QueryError):
                nightly_queries.parse_entry(document, GROUPS)

    def test_one_query_thread_and_two_tries_are_the_least_a_leg_may_ask_for(self) -> None:
        leg = entry(threads=1, tries=2)
        self.assertEqual((1, 2), (leg.threads, leg.tries))

    def test_the_params_are_kept_sorted_so_the_series_identity_does_not_depend_on_their_order(self) -> None:
        first = entry(params={"tier": "1m", "corpus": "bluesky"})
        second = entry(params={"corpus": "bluesky", "tier": "1m"})
        self.assertEqual(first, second)


class CommandTest(unittest.TestCase):

    def command(self, leg: str, raw: dict[str, Any] | None = None) -> list[str]:
        return nightly_queries.command(
            entry(raw), leg, java="/jdk/bin/java", jar=Path("/b/jmh.jar"), store=Path("/s/jsonbench"),
            dump=Path("/o/answers"), probe=Path("/o/p.jsonl"),
        )  # fmt: skip

    def test_a_leg_runs_the_kit_runner_over_the_store_with_every_query_its_tries_and_threads(self) -> None:
        command = self.command("timed")
        main = command.index("io.sirix.query.bench.jsonbench.JsonBenchRunMain")
        self.assertEqual("/jdk/bin/java", command[0])
        self.assertEqual(["-cp", "/b/jmh.jar"], command[main - 2 : main])
        self.assertEqual(
            ["/s/jsonbench", "--tries", "5", "--queries", "1,2,3,4,5", "--threads", "4", "--dump", "/o/answers",
             "--probe", "/o/p.jsonl"],
            command[main + 1 :],
        )  # fmt: skip
        self.assertIn("-Xmx4g", command)
        self.assertIn(f"-Dsirix.offheap.bytes={4 << 30}", command)
        self.assertIn("--enable-preview", command)

    def test_the_allocation_leg_measures_as_conv_302_and_the_timed_leg_does_not(self) -> None:
        timed, alloc = self.command("timed"), self.command("alloc")
        for flag in ("-XX:-DoEscapeAnalysis", "-XX:-UseJVMCICompiler", "-XX:+UseEpsilonGC"):
            self.assertIn(flag, alloc)
            self.assertNotIn(flag, timed)
        self.assertEqual([arg for arg in alloc if arg not in nightly_queries.ALLOCATION_LEG_JVM_ARGS], timed)

    def test_a_clickbench_heap_in_megabytes_sizes_the_page_pool_alike(self) -> None:
        command = self.command("alloc", {**CLICKBENCH, "heap": "512m"})
        self.assertIn("-Xmx512m", command)
        self.assertIn(f"-Dsirix.offheap.bytes={512 << 20}", command)
        self.assertIn("0,2,4,7,12,15,20,23,29,36", command)

    def test_an_unknown_leg_is_refused(self) -> None:
        with self.assertRaises(QueryError):
            self.command("cold")

    def test_the_loader_builds_a_store_from_its_source(self) -> None:
        command = nightly_queries.load_command(
            entry(CLICKBENCH), java="java", jar=Path("/b/jmh.jar"), store=Path("/s/clickbench"), source="generate:1000000:42"
        )
        self.assertEqual(
            ["io.sirix.query.bench.clickbench.ClickBenchLoadMain", "/s/clickbench", "generate:1000000:42"], command[-3:]
        )
        self.assertIn("-Xmx4g", command)


class ProbeTest(unittest.TestCase):

    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "probe.jsonl"
        self.entry = entry(queries=[1, 3], tries=2)

    def read(self, *lines: str) -> dict[int, list[dict[str, int]]]:
        self.path.write_text("".join(line + "\n" for line in lines), encoding="utf-8")
        return nightly_queries.read_probe(self.path, self.entry)

    def test_the_tries_of_every_query_are_read_in_order(self) -> None:
        tries = self.read(probe_line(1, 1, alloc=10), probe_line(1, 2, alloc=20), probe_line(3, 1))
        self.assertEqual([10, 20], [run["alloc_bytes"] for run in tries[1]])
        self.assertEqual(1, len(tries[3]))

    def test_a_malformed_probe_is_refused(self) -> None:
        good = json.loads(probe_line(1, 1))
        cases = {
            "not JSON": "{",
            "not an object": "[1]",
            "a field missing": json.dumps({k: v for k, v in good.items() if k != "cpu_ns"}),
            "a field too many": json.dumps({**good, "extra": 1}),
            "negative": json.dumps({**good, "alloc_bytes": -1}),
            "not a whole number": json.dumps({**good, "wall_ns": 1.5}),
            "boolean": json.dumps({**good, "cpu_ns": True}),
            "query not in the leg": probe_line(2, 1),
        }
        for label, line in cases.items():
            with self.subTest(label), self.assertRaises(QueryError):
                self.read(line)

    def test_a_try_out_of_order_is_refused(self) -> None:
        with self.assertRaises(QueryError):
            self.read(probe_line(1, 2))
        with self.assertRaises(QueryError):
            self.read(probe_line(1, 1), probe_line(1, 1))

    def test_a_missing_probe_is_a_query_error(self) -> None:
        with self.assertRaises(QueryError):
            nightly_queries.read_probe(self.path.with_name("none.jsonl"), self.entry)


class RowsTest(unittest.TestCase):

    def setUp(self) -> None:
        self.entry = entry(queries=[2, 4], tries=3)
        self.tries = {
            2: [json.loads(probe_line(2, n, wall=w, cpu=c, alloc=a)) for n, w, c, a in
                ((1, 900, 9000, 5000), (2, 300, 3100, 1200), (3, 200, 3300, 1100))],
            4: [json.loads(probe_line(4, n, wall=10 * n, cpu=40 * n, alloc=7)) for n in (1, 2, 3)],
        }  # fmt: skip

    def test_the_allocation_leg_records_the_last_try_of_every_query(self) -> None:
        rows, missing = nightly_queries.rows(self.entry, "alloc", self.tries, {}, 3)
        self.assertEqual([], missing)
        self.assertEqual([(2, 1100), (4, 7)], [(int(r["params"]["query"][1:]), r["value"]) for r in rows])
        row = rows[0]
        self.assertEqual("JsonBench.query", row["benchmark"])
        self.assertEqual({"tier": "1m", "query": "q2", "threads": "4"}, row["params"])
        self.assertEqual(("alloc_bytes_per_op", "B/op"), (row["metric"], row["unit"]))
        self.assertEqual(("head", None, None, 3, True), (row["arm"], row["pair"], row["position"], row["process"], row["accepted"]))
        self.assertNotIn("reject_reason", row)

    def test_the_timed_leg_records_the_fastest_later_try_of_each_time_with_its_spread(self) -> None:
        rows, missing = nightly_queries.rows(self.entry, "timed", self.tries, {}, 1)
        self.assertEqual([], missing)
        by = {(r["params"]["query"], r["metric"]): r for r in rows}
        self.assertEqual(4, len(by))
        cpu, wall = by[("q2", "cpu_ns_per_op")], by[("q2", "ns_per_op")]
        # The first try (cold: class loading, compilation, page faults) is never a figure of the timed leg.
        self.assertEqual((3100, {"count": 2, "min": 3100, "max": 3300}), (cpu["value"], cpu["samples"]))
        self.assertEqual((200, {"count": 2, "min": 200, "max": 300}), (wall["value"], wall["samples"]))
        self.assertEqual(("ns/op", "ns/op"), (cpu["unit"], wall["unit"]))
        self.assertEqual(80, by[("q4", "cpu_ns_per_op")]["value"])

    def test_a_query_with_a_wrong_answer_is_recorded_as_rejected_with_its_reason(self) -> None:
        for leg in nightly_queries.LEGS:
            rows, _missing = nightly_queries.rows(self.entry, leg, self.tries, {4: "q4: the answer differs"}, 1)
            for row in rows:
                with self.subTest(leg=leg, query=row["params"]["query"]):
                    wrong = row["params"]["query"] == "q4"
                    self.assertEqual(not wrong, row["accepted"])
                    self.assertEqual("q4: the answer differs" if wrong else None, row.get("reject_reason"))

    def test_a_query_whose_tries_did_not_all_run_records_nothing_and_says_so(self) -> None:
        tries = {2: self.tries[2][:2]}
        for leg in nightly_queries.LEGS:
            rows, missing = nightly_queries.rows(self.entry, leg, tries, {}, 1)
            self.assertEqual([], rows)
            self.assertEqual(
                [f"JsonBench.query{{query=q2}} {leg}: 2 of 3 tries ran", f"JsonBench.query{{query=q4}} {leg}: 0 of 3 tries ran"],
                missing,
            )

    def test_a_time_below_the_clock_resolution_is_not_a_measurement(self) -> None:
        tries = copy.deepcopy(self.tries)
        tries[4][1]["cpu_ns"] = 0
        rows, missing = nightly_queries.rows(self.entry, "timed", tries, {}, 1)
        self.assertNotIn(("q4", "cpu_ns_per_op"), {(r["params"]["query"], r["metric"]) for r in rows})
        self.assertIn(("q4", "ns_per_op"), {(r["params"]["query"], r["metric"]) for r in rows})
        self.assertEqual(["JsonBench.query{query=q4} timed: cpu_ns_per_op is below the timer's resolution"], missing)
        # An allocation of zero bytes is a measurement: a query that stops allocating is the best news there is.
        tries[4][2]["alloc_bytes"] = 0
        rows, missing = nightly_queries.rows(self.entry, "alloc", tries, {}, 1)
        self.assertEqual(([1100, 0], []), ([r["value"] for r in rows], missing))
        # One nanosecond is a reading of the clock, not below it.
        for attempt in tries[4][1:]:
            attempt["cpu_ns"] = attempt["wall_ns"] = 1
        rows, missing = nightly_queries.rows(self.entry, "timed", tries, {}, 1)
        self.assertEqual([], missing)
        self.assertEqual({1}, {r["value"] for r in rows if r["params"]["query"] == "q4"})

    def test_an_unknown_leg_is_refused(self) -> None:
        with self.assertRaises(QueryError):
            nightly_queries.rows(self.entry, "cold", self.tries, {}, 1)


class AnswerTest(unittest.TestCase):

    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.dump = Path(directory.name) / "answers"
        self.dump.mkdir()

    def test_the_jsonbench_answers_equal_to_the_references_pass(self) -> None:
        for index in range(1, 6):
            (self.dump / f"q{index}.jsonl").write_text(jsonbench_answer(index), encoding="utf-8")
        self.assertEqual({}, nightly_queries.check_answers(entry(), self.dump))

    def test_a_jsonbench_answer_that_differs_or_is_missing_is_named(self) -> None:
        for index in range(1, 5):
            (self.dump / f"q{index}.jsonl").write_text(jsonbench_answer(index), encoding="utf-8")
        rows = jsonbench_answer(2).splitlines()
        first = json.loads(rows[0])
        first[1] += 1
        (self.dump / "q2.jsonl").write_text("\n".join([json.dumps(first), *rows[1:]]) + "\n", encoding="utf-8")
        (self.dump / "q3.jsonl").write_text("{", encoding="utf-8")
        wrong = nightly_queries.check_answers(entry(), self.dump)
        self.assertEqual([2, 3, 5], sorted(wrong))
        self.assertTrue(wrong[2].startswith("q2: the answer differs from the reference ("), wrong[2])
        self.assertIn("unreadable answer", wrong[3])
        self.assertEqual("q5: no answer was written", wrong[5])

    def test_the_clickbench_answers_equal_to_the_references_pass_and_a_changed_value_does_not(self) -> None:
        reference = REFERENCES / "clickbench-synthetic-1m"
        for path in reference.glob("q*.jsonl"):
            shutil.copy(path, self.dump / path.name)
        clickbench = entry(CLICKBENCH)
        self.assertEqual({}, nightly_queries.check_answers(clickbench, self.dump))
        (self.dump / "q04.jsonl").write_text("[487241]\n", encoding="utf-8")
        (self.dump / "q36.jsonl").unlink()
        wrong = nightly_queries.check_answers(clickbench, self.dump)
        self.assertEqual([4, 36], sorted(wrong))
        self.assertTrue(wrong[4].startswith("q04: the answer differs from the reference (MISMATCH"), wrong[4])
        self.assertEqual("q36: no answer was written", wrong[36])

    def test_a_reorder_that_sql_leaves_free_is_not_a_wrong_answer(self) -> None:
        # Q07 orders by count only: rows of equal count may come in any order.
        reference = REFERENCES / "clickbench-synthetic-1m"
        for path in reference.glob("q*.jsonl"):
            shutil.copy(path, self.dump / path.name)
        rows = (reference / "q07.jsonl").read_text(encoding="utf-8").splitlines()
        counts = [json.loads(row)[1] for row in rows]
        tie = next(i for i in range(len(counts) - 1) if counts[i] == counts[i + 1])
        rows[tie], rows[tie + 1] = rows[tie + 1], rows[tie]
        (self.dump / "q07.jsonl").write_text("\n".join(rows) + "\n", encoding="utf-8")
        self.assertEqual({}, nightly_queries.check_answers(entry(CLICKBENCH), self.dump))
        # Out of the order SQL asks for is wrong.
        rows[0], rows[-1] = rows[-1], rows[0]
        (self.dump / "q07.jsonl").write_text("\n".join(rows) + "\n", encoding="utf-8")
        self.assertEqual([7], list(nightly_queries.check_answers(entry(CLICKBENCH), self.dump)))

    def test_a_missing_reference_refuses_the_check(self) -> None:
        with self.assertRaises(QueryError):
            nightly_queries.check_answers(entry(reference="none"), self.dump)

    def test_every_shipped_reference_is_committed_with_its_format(self) -> None:
        for raw in (JSONBENCH, CLICKBENCH):
            leg = entry(raw)
            for index in leg.queries:
                with self.subTest(leg=leg.kit, query=index):
                    name = nightly_queries.KITS[leg.kit][2].format(index=index)
                    self.assertTrue((REFERENCES / leg.reference / name).is_file())
        marker = (REFERENCES / "clickbench-synthetic-1m" / ".clickbench-result-format").read_text(encoding="utf-8")
        self.assertEqual("clickbench-jsonl-v2-lossless-float64", marker.strip())


class FakeSteps:
    """Stands in for the corpus scripts and the loaders: records the calls, writes what a step would write."""

    def __init__(self, corpus: bytes = b"", fail: Sequence[str] = ()) -> None:
        self.calls: list[list[str]] = []
        self.corpus = corpus
        self.fail = set(fail)

    def __call__(self, command: Sequence[str], log: Path) -> int:
        self.calls.append(list(command))
        step = next((name for name in ("download-data.sh", "clean-corpus.py", "LoadMain") if any(name in a for a in command)), "")
        if any(name in step for name in self.fail):
            return 3
        if step == "clean-corpus.py":
            (Path(command[-2]) / f"bluesky-{command[-1]}-clean.ndjson").write_bytes(self.corpus)
        if step == "LoadMain":
            Path(command[-2]).mkdir(parents=True)
        return 0


class PrepareTest(unittest.TestCase):

    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.base = Path(directory.name)
        self.data = self.base / "data"
        self.stores = self.base / "stores"
        self.content = b'{"did":"a"}\n'
        pinned = mock.patch.dict(nightly_queries.CORPUS_SHA256, {"1m": hashlib.sha256(self.content).hexdigest()})
        pinned.start()
        self.addCleanup(pinned.stop)

    def prepare(self, steps: FakeSteps, entries: Sequence[nightly_queries.QueryEntry] | None = None) -> list[str]:
        return nightly_queries.prepare(
            entries if entries is not None else [entry(), entry(CLICKBENCH)],
            java="java", jar=Path("/b/jmh.jar"), data=self.data, stores=self.stores, execute=steps,
        )  # fmt: skip

    def test_a_missing_corpus_is_fetched_cleaned_checked_and_both_stores_loaded(self) -> None:
        steps = FakeSteps(self.content)
        self.assertEqual([], self.prepare(steps))
        self.assertEqual(["bash", str(nightly_queries.KIT_DIRECTORY / "jsonbench" / "download-data.sh"), "1m", str(self.data)], steps.calls[0])
        self.assertEqual([str(self.data), "1m"], steps.calls[1][-2:])
        jsonbench_load, clickbench_load = steps.calls[2], steps.calls[3]
        self.assertEqual(
            ["io.sirix.query.bench.jsonbench.JsonBenchLoadMain", str(self.stores / "jsonbench"), str(self.data / "bluesky-1m-clean.ndjson")],
            jsonbench_load[-3:],
        )
        self.assertEqual(
            ["io.sirix.query.bench.clickbench.ClickBenchLoadMain", str(self.stores / "clickbench"), "generate:1000000:42"],
            clickbench_load[-3:],
        )
        self.assertEqual(4, len(steps.calls))

    def test_an_intact_cached_corpus_is_not_fetched_again(self) -> None:
        self.data.mkdir()
        (self.data / "bluesky-1m-clean.ndjson").write_bytes(self.content)
        steps = FakeSteps()
        self.assertEqual([], self.prepare(steps, [entry()]))
        self.assertEqual(1, len(steps.calls))
        self.assertIn("io.sirix.query.bench.jsonbench.JsonBenchLoadMain", steps.calls[0])

    def test_a_cached_corpus_that_changed_is_fetched_again(self) -> None:
        self.data.mkdir()
        (self.data / "bluesky-1m-clean.ndjson").write_bytes(b"stale")
        steps = FakeSteps(self.content)
        self.assertEqual([], self.prepare(steps, [entry()]))
        self.assertEqual(3, len(steps.calls))

    def test_a_corpus_that_is_not_the_one_the_references_were_computed_from_is_refused(self) -> None:
        steps = FakeSteps(b"another corpus\n")
        failures = self.prepare(steps)
        self.assertEqual(1, len(failures))
        self.assertIn("SHA-256", failures[0])
        self.assertIn("JsonBench.query", failures[0])
        # The other kit's store is loaded all the same: the recorder records the legs it can.
        self.assertTrue((self.stores / "clickbench").is_dir())
        self.assertFalse((self.stores / "jsonbench").exists())

    def test_a_failed_step_is_named_and_loads_nothing_of_its_kit(self) -> None:
        for step in ("download-data.sh", "clean-corpus.py"):
            with self.subTest(step):
                shutil.rmtree(self.stores, ignore_errors=True)
                failures = self.prepare(FakeSteps(self.content, fail=[step]), [entry()])
                self.assertEqual(1, len(failures))
                self.assertIn(f"{'download' if step.startswith('download') else 'clean'} exited 3", failures[0])
                self.assertFalse((self.stores / "jsonbench").exists())

    def test_a_corpus_step_that_writes_no_corpus_is_refused(self) -> None:
        class NoCorpus(FakeSteps):
            def __call__(self, command: Sequence[str], log: Path) -> int:
                self.calls.append(list(command))
                return 0

        failures = self.prepare(NoCorpus(), [entry()])
        self.assertEqual(1, len(failures))
        self.assertIn("was not written", failures[0])

    def test_a_failed_load_is_named(self) -> None:
        failures = self.prepare(FakeSteps(self.content, fail=["LoadMain"]), [entry(CLICKBENCH)])
        self.assertEqual(1, len(failures))
        self.assertIn("the clickbench load exited 3", failures[0])

    def test_a_store_is_loaded_into_a_fresh_directory_only(self) -> None:
        (self.stores / "clickbench").mkdir(parents=True)
        steps = FakeSteps(self.content)
        failures = self.prepare(steps, [entry(CLICKBENCH)])
        self.assertEqual(1, len(failures))
        self.assertIn("exists", failures[0])
        self.assertEqual([], steps.calls)

    def test_one_store_per_kit(self) -> None:
        steps = FakeSteps(self.content)
        second = entry(CLICKBENCH, benchmark="ClickBench.small", source="generate:1000:7")
        failures = self.prepare(steps, [entry(CLICKBENCH), second, entry(CLICKBENCH, benchmark="ClickBench.again")])
        self.assertEqual(1, len(failures))
        self.assertIn("ClickBench.small", failures[0])
        self.assertIn("one store per kit", failures[0])
        self.assertEqual(1, len(steps.calls))

    def test_the_corpus_directory_is_created_when_the_cache_did_not_restore_one(self) -> None:
        self.data = self.base / "cache" / "query-data"
        steps = FakeSteps(self.content)
        self.assertEqual([], self.prepare(steps, [entry()]))
        self.assertTrue((self.data / "bluesky-1m-clean.ndjson").is_file())


class ExecuteProcessTest(unittest.TestCase):
    """The executor every step and leg runs through: its output in the log, its exit status returned."""

    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.log = Path(directory.name) / "not" / "yet" / "step.log"

    def test_the_output_and_errors_go_to_the_log_and_the_exit_status_is_returned(self) -> None:
        script = "import sys; print('to stdout', flush=True); print('to stderr', file=sys.stderr); sys.exit(3)"
        self.assertEqual(3, nightly_queries.execute_process([sys.executable, "-c", script], self.log))
        self.assertEqual("to stdout\nto stderr\n", self.log.read_text(encoding="utf-8"))
        self.assertEqual(0, nightly_queries.execute_process([sys.executable, "-c", "pass"], self.log))
        self.assertEqual("", self.log.read_text(encoding="utf-8"))

    def test_a_program_that_cannot_start_is_a_failure_named_in_the_log(self) -> None:
        missing = str(self.log.parent / "no-such-program")
        self.assertEqual(124, nightly_queries.execute_process([missing], self.log))
        self.assertIn(f"cannot start {missing}", self.log.read_text(encoding="utf-8"))


class CommandLineTest(unittest.TestCase):

    def test_prepare_reads_the_shipped_set_and_reports_what_it_could_not_prepare(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            calls: list[Sequence[str]] = []
            with mock.patch.object(
                nightly_queries, "prepare", side_effect=lambda entries, **kw: calls.append(entries) or ["x: no"]
            ), contextlib.redirect_stderr(io.StringIO()) as err:
                code = nightly_queries.main(
                    ["prepare", "--jar", "j.jar", "--java", "java", "--data", str(base / "d"), "--stores", str(base / "s")]
                )
            self.assertEqual(1, code)
            self.assertEqual("not prepared: x: no\n", err.getvalue())
            self.assertEqual({"jsonbench", "clickbench"}, {leg.kit for leg in calls[0]})
            with mock.patch.object(nightly_queries, "prepare", return_value=[]), contextlib.redirect_stdout(io.StringIO()) as out:
                self.assertEqual(
                    0,
                    nightly_queries.main(
                        ["prepare", "--jar", "j.jar", "--java", "java", "--data", str(base / "d"), "--stores", str(base / "s")]
                    ),
                )
            self.assertEqual(f"prepared the stores of clickbench, jsonbench in {base / 's'}\n", out.getvalue())

    def test_a_prepare_without_its_paths_is_a_usage_error(self) -> None:
        complete = ["prepare", "--jar", "j.jar", "--java", "java", "--data", "d", "--stores", "s"]
        for missing in ("--jar", "--java", "--data", "--stores"):
            argv = [arg for index, arg in enumerate(complete) if missing not in complete[index - 1 : index + 1]]
            with self.subTest(missing), contextlib.redirect_stderr(io.StringIO()) as err, self.assertRaises(SystemExit) as stop:
                nightly_queries.main(argv)
            self.assertEqual(2, stop.exception.code)
            self.assertIn(missing, err.getvalue())
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as stop:
            nightly_queries.main([])
        self.assertEqual(2, stop.exception.code)

    def test_an_invalid_set_is_a_usage_error(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            manifest = Path(directory) / "set.json"
            manifest.write_text(json.dumps({"schema": 1, "queries": "no"}), encoding="utf-8")
            with contextlib.redirect_stderr(io.StringIO()) as err:
                code = nightly_queries.main(
                    ["prepare", "--jar", "j", "--java", "java", "--data", directory, "--stores", directory, "--manifest", str(manifest)]
                )
            self.assertEqual(2, code)
            self.assertIn("nightly_queries.py: manifest:", err.getvalue())


if __name__ == "__main__":
    unittest.main()
