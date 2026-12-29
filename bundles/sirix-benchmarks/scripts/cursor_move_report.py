#!/usr/bin/env python3
"""Tables of cursor-move-gate.sh: counts and allocation per operation, and rows for timed_gate.py.

    cursor_move_report.py counts DIR                    exit 1 if a candidate executes or stores more
    cursor_move_report.py allocation DIR                exit 1 if a candidate allocates or stores more
    cursor_move_report.py rows JMH.json --arm A --pair P --position 1|2
    cursor_move_report.py differences ROWS.jsonl        paired differences without a verdict

`rows` and `differences` import the shared benchmark tools, which the shell script puts on PYTHONPATH.
Standard library only.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Iterable

ARMS = ("baseline", "candidate")
EMPTY = "nothing"
# The simulated caches and the threads of the JVM add this much to equal code (CURSOR_MOVE_GATE.md).
INSTRUCTION_TOLERANCE = 0.01
# Every compiler thread of HotSpot runs this function, and no other thread does.
COMPILER = "CompileBroker::compiler_thread_loop"

Shape = tuple[str, ...]
Figures = dict[str, dict[str, float]]


class ReportError(ValueError):
    """The input is incomplete or malformed."""


def callgrind_dumps(directory: Path) -> Figures:
    """The totals of every dump in a directory by the operation its trigger names.

    A dump has a file per thread. The threads of an operation are added up without those of the JIT
    compilers: they work on whatever became hot, in one operation or in the next. A thread keeps its
    number, and one dump that names its loop gives it away: a dump taken while one method is being
    compiled does not name it.
    """
    dumped = []
    compilers = set()
    for path in sorted(directory.glob("callgrind.out*")):
        if path.name == "callgrind.out" and path.stat().st_size == 0:
            continue  # opened at the start; with a file per thread nothing is written to it
        number, _, thread = path.name.removeprefix("callgrind.out").partition("-")
        operation, events, totals = None, None, None
        with path.open(encoding="utf-8", errors="replace") as lines:
            for line in lines:
                if line.startswith("desc: Trigger: "):
                    trigger = line.removeprefix("desc: Trigger: ").strip()
                    operation = trigger.rsplit(" ", 1)[-1]
                elif line.startswith("events: "):
                    events = line.split()[1:]
                elif line.startswith(("summary: ", "totals: ")):
                    totals = [int(value) for value in line.split()[1:]]
                elif line.startswith(("fn=", "cfn=")) and COMPILER in line:
                    compilers.add(thread)
        if events is None or totals is None:
            raise ReportError(f"{path}: not a callgrind profile")
        dumped.append((path, number, thread, operation, events, totals))

    dumps: Figures = {}
    numbers: dict[str, str] = {}
    for path, number, thread, operation, events, totals in dumped:
        if operation in (None, "termination", "settle") or thread in compilers:
            continue
        if numbers.setdefault(operation, number) != number:
            raise ReportError(f"{path}: a second dump of {operation}")
        sums = dumps.setdefault(operation, dict.fromkeys(events, 0))
        for event, value in zip(events, totals):
            sums[event] += value
    if EMPTY not in dumps:
        raise ReportError(f"{directory}: no dump of the empty loop")
    return dumps


def printed(path: Path) -> tuple[dict[str, int], int]:
    """How many operations every dump counted and how many bytes the store took, as the run printed them."""
    operations: dict[str, int] = {}
    stored = 0
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        words = line.split()
        if len(words) == 3 and words[0] == "counted":
            operations[words[1]] = int(words[2])
        elif len(words) == 2 and words[0] == "stored":
            stored = int(words[1])
    if stored < 1:
        raise ReportError(f"{path}: the run did not finish")
    return operations, stored


def per_operation(dumps: Figures, operations: dict[str, int], empty_loop: dict[str, float]) -> Figures:
    """Instructions, first-level and last-level misses per operation, without the empty loop given."""
    if dumps.keys() != operations.keys() or min(operations.values()) < 1:
        raise ReportError(f"dumps of {sorted(dumps)}, but counts of {sorted(operations)}")

    def figures(events: dict[str, float]) -> dict[str, float]:
        return {
            "instructions": events["Ir"],
            "first-level misses": events["I1mr"] + events["D1mr"] + events["D1mw"],
            "last-level misses": events["ILmr"] + events["DLmr"] + events["DLmw"],
        }

    empty = figures(empty_loop)
    return {
        operation: {
            name: value / operations[operation] - empty[name] / operations[EMPTY]
            for name, value in figures(events).items()
        }
        for operation, events in dumps.items()
        if operation != EMPTY
    }


def paired(by_arm: dict[str, dict[Shape, Figures]]) -> Iterable[tuple[Shape, str, dict[str, float], dict[str, float]]]:
    """Every shape and operation with its two arms; an arm that lacks one is refused."""
    baseline, candidate = (by_arm.get(arm, {}) for arm in ARMS)
    if not baseline or baseline.keys() != candidate.keys():
        raise ReportError("the two arms were not measured for the same shapes")
    for shape in sorted(baseline):
        if baseline[shape].keys() != candidate[shape].keys():
            raise ReportError(f"{' '.join(shape)}: the two arms were not measured for the same operations")
        for operation, figures in baseline[shape].items():
            yield shape, operation, figures, candidate[shape][operation]


def stored_bytes(by_arm: dict[str, dict[Shape, int]]) -> tuple[list[str], bool]:
    """The size of the stores, which no move and no change to a move may alter."""
    lines = []
    more = False
    for shape, old in sorted(by_arm.get(ARMS[0], {}).items()):
        new = by_arm.get(ARMS[1], {}).get(shape)
        if new is None:
            raise ReportError(f"{' '.join(shape)}: only one arm has a store")
        more |= new > old
        lines.append(f"stored {' '.join(shape)}: {old} → {new} bytes{' MORE' if new > old else ''}")
    return lines, more


def counts(directory: Path) -> tuple[str, bool]:
    runs: dict[str, dict[Shape, tuple[Figures, dict[str, int]]]] = {}
    empty_loops: dict[Shape, dict[str, float]] = {}
    stored: dict[str, dict[Shape, int]] = {}
    for path in sorted(entry for entry in directory.iterdir() if entry.is_dir()):
        arm, *parts = path.name.split("-")
        shape = tuple(parts)
        dumps = callgrind_dumps(path)
        operations, size = printed(path / "log.txt")
        runs.setdefault(arm, {})[shape] = dumps, operations
        stored.setdefault(arm, {})[shape] = size
        # One loop for both arms: it is the same source, and what the compiler makes of it differs from
        # run to run by more than many operations differ between the arms.
        empty_loops[shape] = min(empty_loops.get(shape, dumps[EMPTY]), dumps[EMPTY], key=lambda loop: loop["Ir"])
    by_arm = {
        arm: {shape: per_operation(*run, empty_loops[shape]) for shape, run in shapes.items()}
        for arm, shapes in runs.items()
    }
    lines = [
        "| shape | operation | instructions | change | first-level misses | last-level misses |",
        "| --- | --- | ---: | ---: | ---: | ---: |",
    ]
    more = False
    for shape, operation, old, new in paired(by_arm):
        ratio = new["instructions"] / old["instructions"] - 1
        slower = ratio > INSTRUCTION_TOLERANCE
        more |= slower
        mark = " MORE" if slower else " above" if round(ratio, 4) > 0 else ""
        lines.append(
            f"| {' '.join(shape)} | {operation} | {old['instructions']:.0f} → {new['instructions']:.0f} "
            f"| {100 * ratio:+.1f} %{mark} "
            f"| {old['first-level misses']:.1f} → {new['first-level misses']:.1f} "
            f"| {old['last-level misses']:.2f} → {new['last-level misses']:.2f} |"
        )
    sizes, larger = stored_bytes(stored)
    return "\n".join([*lines, "", *sizes]), more or larger


def allocation(directory: Path) -> tuple[str, bool]:
    by_arm: dict[str, dict[Shape, Figures]] = {}
    stored: dict[str, dict[Shape, int]] = {}
    for path in sorted(directory.glob("*.txt")):
        arm, *store = path.stem.split("-")
        stored.setdefault(arm, {})[tuple(store)] = printed(path)[1]
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.startswith("allocation "):
                *shape, operation, value = line.split()[1:]
                figures = by_arm.setdefault(arm, {}).setdefault(tuple(shape), {})
                if operation != EMPTY:
                    figures[operation] = {"bytes": float(value)}
    lines = ["| shape | operation | bytes per operation |", "| --- | --- | ---: |"]
    more = False
    for shape, operation, old, new in paired(by_arm):
        grew = new["bytes"] > old["bytes"]
        more |= grew
        lines.append(
            f"| {' '.join(shape)} | {operation} | {old['bytes']:.1f} → {new['bytes']:.1f}{' MORE' if grew else ''} |"
        )
    sizes, larger = stored_bytes(stored)
    return "\n".join([*lines, "", *sizes]), more or larger


def rows(path: Path, arm: str, pair: int, position: int) -> str:
    import bench_ledger

    document = json.loads(path.read_text(encoding="utf-8"))
    converted = bench_ledger.jmh_rows(
        document, arm=arm, pair=pair, position=position, process=pair, source=path.name
    )
    return "\n".join(json.dumps(row, sort_keys=True) for row in converted)


def differences(path: Path) -> str:
    import timed_gate

    measured = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]
    series, _ = timed_gate.collect_series(measured, None)
    lines = ["too few pairs for a verdict; the mean differences are:"]
    for item in series:
        ratios = item.ratios()
        difference = timed_gate.percent(sum(ratios) / len(ratios))
        lines.append(f"{item.label:<90} {len(ratios):>3} pair(s) {difference:+.1f} %")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Tables of cursor-move-gate.sh.")
    commands = parser.add_subparsers(dest="command", required=True)
    counting = commands.add_parser("counts")
    counting.add_argument("directory", type=Path)
    commands.add_parser("allocation").add_argument("directory", type=Path)
    converting = commands.add_parser("rows")
    converting.add_argument("json", type=Path)
    converting.add_argument("--arm", choices=ARMS, required=True)
    converting.add_argument("--pair", type=int, required=True)
    converting.add_argument("--position", type=int, choices=(1, 2), required=True)
    commands.add_parser("differences").add_argument("rows", type=Path)
    args = parser.parse_args(argv)
    more = False
    try:
        if args.command == "counts":
            text, more = counts(args.directory)
        elif args.command == "allocation":
            text, more = allocation(args.directory)
        elif args.command == "rows":
            text = rows(args.json, args.arm, args.pair, args.position)
        else:
            text = differences(args.rows)
    except (ReportError, OSError, KeyError, ValueError) as error:
        print(f"cursor_move_report.py: {type(error).__name__}: {error}", file=sys.stderr)
        return 2
    print(text)
    return 1 if more else 0


if __name__ == "__main__":
    sys.exit(main())
