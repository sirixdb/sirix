#!/usr/bin/env python3
"""The TXN-908 write-path gate (spec/TXN-transactions-durability.md#txn-908--write-path-timed-acceptance).

Written from the specification before the descendant-count implementation exists. Before that
implementation merges it MUST pass a CONV-302 timed comparison of the benchmarks in
DescendantCountWriteBenchmark (bundles/sirix-benchmarks). This module is the gate's definition, written
before any run as CONV-302 requires of a plan:

* the arms: `baseline`, the product built from the `main` commit the implementation branches from, on its
  defaults (hashKind NONE, so no counts); `candidate`, the implementation on its defaults (counts on,
  hashKind NONE). Each arm runs in fresh processes, alternating, one JMH fork per measurement.
* the cases: every benchmark for JSON and XML, with the candidate's defaults and with its
  descendantCounts set to false (variant `countsOff`, which the baseline runs on its defaults), plus
  benchmark 2 with ROLLING hashing on both arms (variant `rolling`).
* the verdicts each case needs, on top of timed_gate.py's analysis (4% floor, noise threshold, stop
  rule) and its allocation check, which every case MUST pass.

It times nothing and launches nothing: `plan` prints the plan and the commands a driver runs (see the
README beside this file), and `accept` applies TXN-908's acceptance to a run that bench_ledger.py has
judged. Standard library only.

    txn908_gate.py plan
    txn908_gate.py accept --run DIR          # a judged run directory (bench_ledger.py judge --run DIR)
    txn908_gate.py accept --verdicts FILE    # verdict rows, JSON Lines, as bench_ledger.py writes them

Exit status of accept: 0 accepted, 1 refused (a regression, a missing improvement or a failed allocation
check), 2 invalid input, 3 not acceptance yet (an unstable case: CONV-302's issue rule, then a new run).
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "common"))

import timed_gate  # noqa: E402
from timed_gate import GateError  # noqa: E402

REQUIREMENT = "TXN-908"
BENCHMARK_CLASS = "DescendantCountWriteBenchmark"
JMH_INCLUDE = r".*\." + BENCHMARK_CLASS + r"\..*"
ARM_PROPERTY = "sirix.bench.txn908.arm"

SINGLE_INSERT = "singleInsertCommit"
BULK_IMPORT = "bulkImport"
DELETE_SCALAR = "deleteScalarCommit"
DELETE_SUBTREE = "deleteSubtreeCommit"
BENCHMARK_METHODS = (SINGLE_INSERT, BULK_IMPORT, DELETE_SCALAR, DELETE_SUBTREE)

MODELS = ("JSON", "XML")
DEFAULT = "default"
COUNTS_OFF = "countsOff"
ROLLING = "rolling"

# TXN-908: "unchanged" or "improvement"; benchmark 2 with ROLLING on both arms must improve, because the
# candidate no longer reads imported pages back.
NO_REGRESSION = frozenset({timed_gate.UNCHANGED, timed_gate.IMPROVEMENT})
MUST_IMPROVE = frozenset({timed_gate.IMPROVEMENT})

# The fork's fixed off-heap budget and the corpus of benchmark 2 (DescendantCountWriteBenchmark): the
# storage-epoch bound is one eighth of the budget in 64 KiB frames, floored at 16 pages, and the corpus
# must fill at least eight of them (TXN-908 benchmark 2, TXN-907 clause 4).
ALLOCATOR_BYTES = 256 * 1024 * 1024
EPOCH_BUDGET_SHARE = 0.125
RECORD_PAGE_FRAME_BYTES = 1 << 16
EPOCH_BOUND_FLOOR_PAGES = 16
SLOTS_PER_RECORD_PAGE = 1024
IMPORT_ITEMS = 1_500_000
IMPORT_SLOTS_PER_ITEM = 3
EPOCH_BOUND_MULTIPLE = 8

# The common JVM flags of every fork, besides the arm property (the benchmark's @Fork adds its own).
_ARM_FLAG = "-D" + ARM_PROPERTY + "={arm}"
# CONV-302 allocation legs: escape analysis and the Graal JIT off, a collector that never collects, single
# shot with a batch size. Every TXN-908 operation is prepared by an invocation-level fixture, so the batch
# is one operation; the operations allocate kilobytes to megabytes, so the whole-byte figure is not
# dominated by the residual the batch exists to amortize.
ALLOCATION_FLAGS = ("-XX:+UnlockExperimentalVMOptions", "-XX:+UseEpsilonGC", "-XX:-DoEscapeAnalysis",
                    "-XX:-UseJVMCICompiler")
# Epsilon never frees, so the heap must hold every warmup and measured operation of a leg.
ALLOCATION_LEGS = {
    SINGLE_INSERT: {"warmup": 20, "iterations": 50, "heap": "8g"},
    DELETE_SCALAR: {"warmup": 20, "iterations": 50, "heap": "8g"},
    DELETE_SUBTREE: {"warmup": 20, "iterations": 50, "heap": "8g"},
    BULK_IMPORT: {"warmup": 1, "iterations": 2, "heap": "48g"},
}


@dataclass(frozen=True)
class Case:
    """One judged series: a benchmark, its parameters and the verdicts that accept it."""

    benchmark: str
    model: str
    variant: str
    accepted: frozenset[str]

    @property
    def name(self) -> str:
        """The benchmark name bench_ledger.py records for a JMH result: class and method."""
        return f"{BENCHMARK_CLASS}.{self.benchmark}"

    @property
    def params(self) -> dict[str, str]:
        return {"model": self.model, "variant": self.variant}

    @property
    def key(self) -> tuple[str, tuple[tuple[str, str], ...]]:
        return self.name, tuple(sorted(self.params.items()))

    @property
    def label(self) -> str:
        return timed_gate.series_label(self.name, self.params, "").strip()


def cases() -> list[Case]:
    """Every case TXN-908 judges, in benchmark order."""
    result = []
    for benchmark in BENCHMARK_METHODS:
        variants = (DEFAULT, COUNTS_OFF, ROLLING) if benchmark == BULK_IMPORT else (DEFAULT, COUNTS_OFF)
        for model in MODELS:
            for variant in variants:
                result.append(Case(benchmark, model, variant, MUST_IMPROVE if variant == ROLLING else NO_REGRESSION))
    return result


def epoch_bound_pages(allocator_bytes: int = ALLOCATOR_BYTES) -> int:
    """The plain-transaction storage-epoch bound for an off-heap budget, in record pages."""
    return max(EPOCH_BOUND_FLOOR_PAGES, int(allocator_bytes * EPOCH_BUDGET_SHARE) // RECORD_PAGE_FRAME_BYTES)


def import_pages() -> int:
    """The record pages benchmark 2's corpus fills."""
    return IMPORT_ITEMS * IMPORT_SLOTS_PER_ITEM // SLOTS_PER_RECORD_PAGE


def _allocator_flag() -> str:
    return f"-Dsirix.allocator.maxSize={ALLOCATOR_BYTES // (1024 * 1024)}M"


def timed_command(jar: str, arm: str) -> list[str]:
    """One timed process of an arm: every benchmark, one fork, no profiler (CONV-302)."""
    _require_arm(arm)
    return ["java", "-jar", jar, JMH_INCLUDE, "-f", "1", "-rf", "json", "-rff", f"{{pair}}-{arm}.json",
            "-jvmArgsAppend", _ARM_FLAG.format(arm=arm)]


def allocation_commands(jar: str, arm: str) -> list[list[str]]:
    """The allocation legs of an arm, one fresh process per benchmark with operation allocation profiling and no timing."""
    _require_arm(arm)
    commands = []
    for benchmark, leg in ALLOCATION_LEGS.items():
        flags = " ".join((_ARM_FLAG.format(arm=arm), f"-Xmx{leg['heap']}", *ALLOCATION_FLAGS))
        commands.append([
            "java", "-jar", jar, r".*\." + BENCHMARK_CLASS + r"\." + benchmark + "$", "-f", "1", "-bm", "ss",
            "-bs", "1", "-wi", str(leg["warmup"]), "-i", str(leg["iterations"]), "-prof", "io.sirix.benchmark.OperationAllocationProfiler", "-rf", "json",
            "-rff", f"alloc-{benchmark}-{arm}.json", "-jvmArgsAppend", flags,
        ])
    return commands


def _require_arm(arm: str) -> None:
    if arm not in (timed_gate.BASELINE, timed_gate.CANDIDATE):
        raise GateError(f"{REQUIREMENT}: the arms are baseline and candidate, got {arm!r}")


def plan() -> dict[str, Any]:
    """The gate's plan, as written before the run."""
    if import_pages() < EPOCH_BOUND_MULTIPLE * epoch_bound_pages():
        raise GateError(f"{REQUIREMENT}: benchmark 2's corpus fills {import_pages()} pages, fewer than "
                        f"{EPOCH_BOUND_MULTIPLE} x the storage-epoch bound of {epoch_bound_pages()}")
    return {
        "requirement": REQUIREMENT,
        "kit": "jmh",
        "tier": "gate",
        "arms": {
            timed_gate.BASELINE: "the product built from the main commit the implementation branches from, "
                                 "resources on its defaults (hashKind NONE, no counts)",
            timed_gate.CANDIDATE: "the implementation, resources on its defaults (descendantCounts true, "
                                  "hashKind NONE); variant countsOff sets descendantCounts false",
        },
        "fresh_processes": "one JMH fork per measurement; pairs alternate baseline then candidate",
        "floor_percent": timed_gate.percent(timed_gate.FLOOR),
        "min_pairs": timed_gate.MIN_PAIRS,
        "max_pairs": timed_gate.MAX_PAIRS,
        "judged_benchmarks": sorted({case.name for case in cases()}),
        "cases": [{"benchmark": case.name, "params": case.params, "accepted": sorted(case.accepted)}
                  for case in cases()],
        "allocation_check": "every case, candidate median minus baseline median at most 0 bytes per operation",
        "unstable": "not acceptance: open the benchmark issue under CONV-302 and answer it by a new run",
        "on_failure": "benchmarks 1 and 3 failing reconsiders TXN-902's per-operation design with the captain "
                      "(option Q1 B); no bound is widened",
        "corpus": {"allocator_bytes": ALLOCATOR_BYTES, "epoch_bound_pages": epoch_bound_pages(),
                   "import_pages": import_pages()},
        "fork_flags": [_allocator_flag()],
    }


@dataclass(frozen=True)
class Acceptance:
    """TXN-908's outcome for one judged run."""

    outcome: str  # "accepted", "refused" or "rerun"
    lines: list[str]

    @property
    def exit_status(self) -> int:
        return {"accepted": 0, "refused": 1, "rerun": 3}[self.outcome]


def accept(verdicts: Iterable[Mapping[str, Any]]) -> Acceptance:
    """Apply TXN-908 to the verdict rows of one judged run (timed_gate.judge or bench_ledger.py judge)."""
    expected = {case.key: case for case in cases()}
    seen: dict[tuple[str, tuple[tuple[str, str], ...]], Mapping[str, Any]] = {}
    for row in verdicts:
        for field in ("benchmark", "params", "verdict", "allocation"):
            if field not in row:
                raise GateError(f"{REQUIREMENT}: a verdict row lacks '{field}': {dict(row)!r}")
        key = (str(row["benchmark"]), tuple(sorted(dict(row["params"]).items())))
        if key not in expected:
            raise GateError(f"{REQUIREMENT}: {timed_gate.series_label(key[0], dict(key[1]), '').strip()} is not a case of "
                            f"the gate; the plan judges exactly the TXN-908 cases")
        if key in seen:
            raise GateError(f"{REQUIREMENT}: {expected[key].label} has two verdicts")
        seen[key] = row
    missing = [expected[key].label for key in expected if key not in seen]
    if missing:
        raise GateError(f"{REQUIREMENT}: the run has no verdict for {', '.join(missing)}")

    refused, unstable, lines = [], [], []
    for key, case in expected.items():
        row = seen[key]
        verdict = row["verdict"]
        allocation = row["allocation"]
        problems = []
        if verdict == timed_gate.UNSTABLE:
            unstable.append(case)
            problems.append("unstable: not acceptance, a new run after the benchmark issue")
        elif verdict not in case.accepted:
            problems.append(f"{verdict}, needs {' or '.join(sorted(case.accepted))}")
        if allocation is None:
            problems.append("no allocation check (every case needs one)")
        elif not allocation.get("pass"):
            problems.append(f"allocation delta {allocation.get('delta_bytes'):+d} B/op")
        if problems and not (len(problems) == 1 and verdict == timed_gate.UNSTABLE):
            refused.append(case)
        lines.append(f"{case.label:<70} {verdict:<11} {'ok' if not problems else '; '.join(problems)}")
    if refused:
        outcome = "refused"
        if any(case.benchmark != BULK_IMPORT for case in refused):
            lines.append("benchmark 1 or 3 failed: TXN-902's per-operation design is reconsidered with the captain "
                         "(option Q1 B); no bound is widened")
    elif unstable:
        outcome = "rerun"
    else:
        outcome = "accepted"
    lines.append(f"{REQUIREMENT}: {outcome}")
    return Acceptance(outcome, lines)


def _read_verdicts(path: Path) -> list[dict[str, Any]]:
    rows = []
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError as error:
            raise GateError(f"{path}:{number}: not a JSON object: {error.msg}") from error
        if row.get("kind", "verdict") == "verdict":
            rows.append(row)
    return rows


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="TXN-908 write-path gate definition (CONV-302).")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("plan", help="print the gate's plan and the commands a driver runs")
    accepted = commands.add_parser("accept", help="apply TXN-908 to a judged run")
    source = accepted.add_mutually_exclusive_group(required=True)
    source.add_argument("--run", type=Path, help="a run directory judged by bench_ledger.py judge")
    source.add_argument("--verdicts", type=Path, help="verdict rows, JSON Lines")
    args = parser.parse_args(argv)
    try:
        if args.command == "plan":
            document = plan()
            document["commands"] = {
                arm: {"timed": timed_command(f"<{arm}.jar>", arm),
                      "allocation": allocation_commands(f"<{arm}.jar>", arm)}
                for arm in (timed_gate.BASELINE, timed_gate.CANDIDATE)
            }
            print(json.dumps(document, indent=2))
            return 0
        if args.run is not None:
            import bench_ledger  # noqa: PLC0415 - only the run-directory form needs the ledger

            rows = bench_ledger.recorded_judgement(args.run).verdicts
        else:
            rows = _read_verdicts(args.verdicts)
        result = accept(rows)
    except (GateError, OSError, ValueError) as error:
        print(f"txn908_gate.py: {error}", file=sys.stderr)
        return 2
    print("\n".join(result.lines))
    return result.exit_status


if __name__ == "__main__":
    raise SystemExit(main())
