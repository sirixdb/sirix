#!/usr/bin/env python3
"""Table old against new from the files that `temporal-aggregate-timing.sh count` has written.

    temporal_aggregate_counts.py <count directory>

For each operation and arm the directory holds `<operation>-<arm>.out` with what the process counted
itself and, where the processor has counters, `<operation>-<arm>-counters.out` with
`<operation>-<arm>-counters.perf`, the output of `perf stat -x,`. All figures are per run of the
operation. Exit status 1 if a read of the candidate reads more chunks or heads than the baseline, or
if one below the query level allocates more: these numbers are exact, so any increase is one. What a
whole query allocates and what the processor counts vary with the decisions of the compiler; both are
marked, not judged.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ARMS = ("baseline", "candidate")
SUFFIX = "-baseline.out"
QUERIES = "sh1-q"
WRITES = ("commit-", "publish-", "load-")
# Bytes per run that one more or one less collection of thread-local buffers explains.
ALLOCATION_SLACK = 1.0
MARK = 2.0


OWN = ("allocated", "chunks", "heads", "stored", "coldreads", "coldbytes")


def own_counts(path: Path) -> dict[str, float]:
    """The figures of the lines `runs=<n> allocated=<bytes> ...` and, for reads, `coldbytes=...`, per run."""
    fields: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith(("runs=", "coldbytes=")):
            fields |= dict(field.split("=", 1) for field in line.split())
    if "runs" not in fields:
        raise ValueError(f"{path} holds no counts")
    return {name: float(fields[name]) for name in ("runs", *OWN) if name in fields}


def processor_counts(path: Path) -> dict[str, float]:
    """Sums per event. A hybrid processor reports each event once for each kind of core."""
    counts: dict[str, float] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        fields = line.split(",")
        if len(fields) < 3 or line.startswith("#"):
            continue
        event = re.sub(r"^cpu_\w+/(.*)/(\w*)$", r"\1:\2", fields[2]).rstrip(":")
        if fields[0] == "<not supported>":
            raise ValueError(f"{path}: {event} is not supported")
        if fields[0] != "<not counted>":
            counts[event] = counts.get(event, 0.0) + float(fields[0])
    return counts


def compare(old: float, new: float) -> str:
    if old == new:
        return "="
    if old == 0:
        return "new"
    return f"{100 * (new / old - 1):+.1f} %"


def figures(directory: Path, operation: str) -> dict[str, tuple[float, float]]:
    """Per figure the value of the baseline and that of the candidate."""
    arms = []
    for arm in ARMS:
        own = own_counts(directory / f"{operation}-{arm}.out")
        values = {name: own[name] for name in OWN if name in own}
        counters = directory / f"{operation}-{arm}-counters.perf"
        if counters.exists():
            runs = own_counts(directory / f"{operation}-{arm}-counters.out")["runs"]
            values |= {event: count / runs for event, count in processor_counts(counters).items()}
        arms.append(values)
    return {name: (arms[0][name], arms[1][name]) for name in arms[0] if name in arms[1]}


def main(arguments: list[str]) -> int:
    if len(arguments) != 1:
        print(__doc__, file=sys.stderr)
        return 2
    directory = Path(arguments[0])
    operations = sorted(path.name[: -len(SUFFIX)] for path in directory.glob("*" + SUFFIX))
    if not operations:
        print(f"no counts in {directory}", file=sys.stderr)
        return 2
    failures = []
    print(f"{'operation':28} {'per run':26} {'old':>16} {'new':>16} {'change':>10}")
    for operation in operations:
        shown = operation
        for name, (old, new) in figures(directory, operation).items():
            if old == new == 0:
                continue
            mark = "  MORE" if new > old * (1 + MARK / 100) else ""
            exact = name in ("chunks", "heads") or (name == "allocated" and not operation.startswith(QUERIES))
            exact = exact and not operation.startswith(WRITES)
            if exact and new > old + (ALLOCATION_SLACK if name == "allocated" else 0):
                failures.append(f"{operation}: {name} {old:.1f} -> {new:.1f}")
                mark = "  FAIL"
            print(f"{shown:28} {name:26} {old:16,.1f} {new:16,.1f} {compare(old, new):>10}{mark}")
            shown = ""
    for failure in failures:
        print(f"FAIL: a read does more than the baseline: {failure}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
