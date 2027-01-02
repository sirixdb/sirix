#!/usr/bin/env python3
"""The table of the stage `update` of row-form-timing.sh, from its file latency.txt.

Each line of the file is `<round> <arm> <data> @L <versioning> <case> <changes> <first|compiled> median <n> us, 99th
percentile <n> us, <n> commits`. An arm is better or worse only if its values of all rounds lie on one side of those of the
other arm; anything else is `unclear`.
"""
import re
import statistics
import sys
from collections import defaultdict

LINE = re.compile(r"(\d+) (baseline|candidate) (\w+) @L (\w+) (\w+) (\d+) (first|compiled) median (\d+) us, "
                  r"99th percentile (\d+) us, \d+ commits")
MIN_ROUNDS = 4


def read(lines):
    """The values of each operation: {(data, versioning, case, changes, state, measure): {arm: {round: microseconds}}}."""
    values = defaultdict(lambda: {"baseline": {}, "candidate": {}})
    for number, line in enumerate(lines, 1):
        found = LINE.fullmatch(line.strip())
        if not found:
            raise ValueError(f"line {number} is no result: {line.strip()}")
        pair, arm, data, versioning, case, changes, state, median, late = found.groups()
        for measure, value in (("median", median), ("p99", late)):
            of_arm = values[data, versioning, case, int(changes), state, measure][arm]
            if int(pair) in of_arm:
                raise ValueError(f"line {number} repeats a round: {line.strip()}")
            of_arm[int(pair)] = int(value)
    return values


def verdict(baseline, candidate):
    """`better`, `worse` or `unclear`, for the values of the rounds that both arms have."""
    if min(len(baseline), len(candidate)) < MIN_ROUNDS:
        return "too few rounds"
    if max(candidate) < min(baseline):
        return "better"
    if min(candidate) > max(baseline):
        return "worse"
    return "unclear"


def table(values):
    """The lines of the table, the dearest operations first."""
    rows = []
    for key, arms in values.items():
        rounds = sorted(arms["baseline"].keys() & arms["candidate"].keys())
        if not rounds:
            raise ValueError("no round has both arms: " + " ".join(map(str, key)))
        baseline = [arms["baseline"][pair] for pair in rounds]
        candidate = [arms["candidate"][pair] for pair in rounds]
        old, new = statistics.median(baseline), statistics.median(candidate)
        rows.append((new / max(old, 1), key, old, new, len(rounds), verdict(baseline, candidate)))
    rows.sort(key=lambda row: (-row[0], row[1]))
    yield "| Data | Versioning | Change | Records | Process | Value | Old, us | New, us | Ratio | Rounds | Verdict |"
    yield "|---|---|---|---:|---|---|---:|---:|---:|---:|---|"
    for ratio, key, old, new, rounds, judged in rows:
        yield "| " + " | ".join(map(str, key)) + f" | {old:.0f} | {new:.0f} | {ratio:.2f} | {rounds} | {judged} |"


def main(arguments):
    if len(arguments) != 2:
        print("usage: row_form_updates.py <latency.txt>", file=sys.stderr)
        return 2
    with open(arguments[1], encoding="utf-8") as lines:
        values = read(lines)
    if not values:
        print("no results", file=sys.stderr)
        return 1
    rows = list(table(values))
    print("\n".join(rows))
    return int(any(row.endswith("| worse |") for row in rows))


if __name__ == "__main__":
    sys.exit(main(sys.argv))
