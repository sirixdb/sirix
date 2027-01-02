#!/usr/bin/env python3
"""The table of packed-gaps-timing.sh: time, allocated bytes, page reads and written bytes of each case.

  packed_gaps_table.py <directory of the kit>

It reads the allocated bytes from count/<arm>-allocation.tsv, page reads and written bytes from
count/<arm>-work.tsv, the times from time/<pair>-<arm>.tsv of the pairs that time/accepted names, and time/judged, which is
there when the run ended where CONV-302 allows a verdict. The exit status is 1 when a case takes more than 4 % longer
by the verdict of CONV-302, allocates or reads more, or when the two sides give different answers.
"""
from __future__ import annotations

import sys
from pathlib import Path
from statistics import median

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sirix-query" / "bench" / "common"))
import timed_gate  # noqa: E402

ARMS = (timed_gate.BASELINE, timed_gate.CANDIDATE)
COLUMNS = ("nanoseconds", "allocated", "reads", "bytes")


class KitError(ValueError):
    """Results that cannot be compared."""


def read_results(path: Path) -> tuple[dict[str, dict[str, float]], dict[str, str]]:
    """The figures and the answers of one process, by case."""
    figures: dict[str, dict[str, float]] = {}
    answers: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        fields = line.split("\t")
        if fields[0] == "CASE" and len(fields) == 8:
            if fields[1] in figures:
                raise KitError(f"{path}: {fields[1]} is there twice")
            figures[fields[1]] = dict(zip(COLUMNS, map(float, fields[3:7])))
            answers[fields[1]] = fields[7]
        elif fields[0] == "ANSWER" and len(fields) == 3:
            answers[f"store after: {fields[1]}"] = fields[2]
        else:
            raise KitError(f"{path}: cannot read {line!r}")
    if not figures:
        raise KitError(f"{path}: no case")
    return figures, answers


def read_pair(before: Path, after: Path) -> tuple[dict[str, dict[str, float]], dict[str, dict[str, float]]]:
    """Two processes with the same cases and the same answers."""
    (old, old_answers), (new, new_answers) = read_results(before), read_results(after)
    if list(old) != list(new):
        raise KitError(f"{before} and {after} hold different cases")
    for name, answer in old_answers.items():
        if new_answers.get(name) != answer:
            raise KitError(f"{name}: the two sides give different answers, see {before} and {after}")
    return old, new


def scaled(nanoseconds: float) -> str:
    """A time in the unit that leaves one to three digits in front of the point."""
    for unit, size in (("s", 1e9), ("ms", 1e6), ("us", 1e3)):
        if nanoseconds >= size:
            return f"{nanoseconds / size:.3g} {unit}" if nanoseconds < 1000 * size else f"{nanoseconds / size:.0f} {unit}"
    return f"{nanoseconds:.3g} ns"


def table(directory: Path) -> tuple[str, bool]:
    """The table, and whether every condition that could be judged holds."""
    counts = None
    if (directory / "count").is_dir():
        allocations, work = (read_pair(*(directory / "count" / f"{arm}-{leg}.tsv" for arm in ARMS))
                             for leg in ("allocation", "work"))
        counts = [{name: {**figures, "allocated": allocation[name]["allocated"]} for name, figures in side.items()}
                  for side, allocation in zip(work, allocations)]
    pairs = []
    if (directory / "time" / "accepted").is_file():
        for pair in (directory / "time" / "accepted").read_text(encoding="utf-8").split():
            pairs.append(read_pair(*(directory / "time" / f"{pair}-{arm}.tsv" for arm in ARMS)))
    judged = (directory / "time" / "judged").is_file()
    cases = list(pairs[0][0] if pairs else counts[0] if counts else [])
    if not cases:
        return "nothing was measured", False
    rows = [["case", "time before", "after", "change", "noise", "verdict", "allocated before", "after", "page reads before",
             "after", "bytes written before", "after"]]
    faults, unstable = [], []
    for name in cases:
        row = [name, "-", "-", "-", "-", "not timed"]
        if pairs:
            old, new = ([side[arm][name]["nanoseconds"] for side in pairs] for arm in (0, 1))
            row[1:3] = scaled(median(old)), scaled(median(new))
            if len(pairs) >= 2:
                ratios = timed_gate.log_ratios(list(zip(old, new)))
                difference, threshold = timed_gate.difference_and_threshold(ratios)
                row[3:5] = f"{timed_gate.percent(difference):+.1f} %", f"{timed_gate.percent(threshold):.1f} %"
                row[5] = timed_gate.classify(difference, threshold) if judged else "not judged"
            else:
                row[5] = "not judged"
            if row[5] == timed_gate.REGRESSION:
                faults.append(f"{name}: more than 4 % slower")
            if row[5] == timed_gate.UNSTABLE:
                unstable.append(name)
        if counts:
            if name not in counts[0]:
                raise KitError(f"{name} was timed but not counted")
            old_counts, new_counts = counts[0][name], counts[1][name]
            row += [f"{old_counts['allocated']:,.0f}", f"{new_counts['allocated']:,.0f}", f"{old_counts['reads']:.2f}",
                    f"{new_counts['reads']:.2f}", f"{old_counts['bytes']:,.0f}", f"{new_counts['bytes']:,.0f}"]
            if round(new_counts["allocated"] - old_counts["allocated"]) > 0:
                faults.append(f"{name}: allocates more")
            if new_counts["reads"] > old_counts["reads"]:
                faults.append(f"{name}: reads more pages")
        else:
            row += ["-"] * 6
        rows.append(row)
    lines = ["| " + " | ".join(row) + " |" for row in rows]
    lines.insert(1, "|---|" + "---:|" * (len(rows[0]) - 1))
    lines += ["", f"{len(pairs)} accepted pairs" + ("" if judged else ", no verdict on time")
              + ("" if counts else "; nothing was counted")]
    lines += [f"NOT JUDGED, too much scatter: {name}" for name in unstable]
    lines += [f"FAILED {fault}" for fault in faults]
    if not faults and not unstable and judged and counts:
        lines.append("Every condition holds.")
    return "\n".join(lines), not faults


def main(arguments: list[str]) -> int:
    if len(arguments) != 1:
        print(__doc__, file=sys.stderr)
        return 2
    try:
        text, holds = table(Path(arguments[0]))
    except (KitError, timed_gate.GateError, OSError, ValueError) as error:
        print(f"packed_gaps_table.py: {error}", file=sys.stderr)
        return 1
    print(text)
    return 0 if holds else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
