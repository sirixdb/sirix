#!/usr/bin/env python3
"""Tables of node-history-timing.sh: counted work old against new, and the ratios of a trial run.

    node_history_counts.py DIRECTORY          the files <operation>.<shape>.<round>.<arm>.{perf,txt}
    node_history_counts.py --pairs DIRECTORY  the files <pair>-<arm>.json and alloc-<arm>.json
    node_history_counts.py --leg FILE         refuses an allocation leg that was measured without warm-up

A count is per operation and the median over the rounds. Its spread is the largest distance between
two rounds of one arm. A row is marked MORE when the candidate's median is above the baseline's by
more than either arm's spread, and is a cause to look for, not a verdict: only CONV-302 gives one.
The mark says how long the JIT compiler worked while an arm was counted, if it did: its instructions
and page faults are in the counts.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from statistics import median
from typing import Iterable, Mapping, Sequence

BASELINE = "baseline"
CANDIDATE = "candidate"


class CountError(Exception):
    """A result file that is missing or says nothing."""


def perf_counts(text: str) -> dict[str, float]:
    """The events of one `perf stat -x,` report, without the unit suffix.

    A processor with two kinds of cores reports an event once per kind, as `cpu_core/cycles/u`; the
    parts are added, and a kind on which nothing ran says `<not counted>`.
    """
    counts: dict[str, float] = {}
    for line in text.splitlines():
        fields = line.split(",")
        if line.startswith("#") or len(fields) < 3:
            continue
        name = fields[2]
        if "/" in name:
            name = name.split("/")[1]
        name = name.split(":")[0]
        if fields[0] == "<not supported>":
            raise CountError(f"perf has no counter for {name}")
        if fields[0] != "<not counted>":
            counts[name] = counts.get(name, 0.0) + float(fields[0])
    if not counts:
        raise CountError("a perf report counts nothing")
    return counts


def process_counts(directory: Path, stem: str) -> dict[str, float]:
    """What one process counted, per operation."""
    line = (directory / f"{stem}.txt").read_text().split()
    fields = {name: int(value) for name, value in (field.split("=") for field in line[1:])}
    operations = fields["operations"]
    counts = perf_counts((directory / f"{stem}.perf").read_text())
    counts["allocated bytes"] = fields["allocated"]
    if fields["grown"]:
        counts["stored bytes"] = fields["grown"]
    return {name: value / operations for name, value in counts.items()}


def collect(directory: Path) -> dict[tuple[str, str], dict[str, list[dict[str, float]]]]:
    """Operation and shape -> arm -> the counts of each round."""
    series: dict[tuple[str, str], dict[str, list[dict[str, float]]]] = {}
    for path in sorted(directory.glob("*.txt")):
        operation, shape, _, arm = path.stem.split(".")
        series.setdefault((operation, shape), {}).setdefault(arm, []).append(process_counts(directory, path.stem))
    if not series:
        raise CountError(f"{directory} holds no counts")
    for (operation, shape), arms in series.items():
        if set(arms) != {BASELINE, CANDIDATE}:
            raise CountError(f"{operation} over {shape} was counted with {', '.join(sorted(arms))} only")
    return series


def compare(old: Sequence[float], new: Sequence[float]) -> tuple[float, float, float, bool]:
    """Both medians, the larger spread, and whether the candidate does more than spread explains."""
    before, after = median(old), median(new)
    spread = max(max(old) - min(old), max(new) - min(new))
    return before, after, spread, after - before > spread


def percent(before: float, after: float) -> str:
    return f"{100 * (after / before - 1):+.1f} %" if before else "-"


def number(value: float) -> str:
    """At least three digits of a small value: an operation may take less than a microsecond."""
    return f"{value:,.1f}" if value >= 100 or value == 0 else f"{value:.3g}"


def compiled(directory: Path, operation: str, shape: str) -> int:
    """The longest JIT compilation, in ms, that any process counted with this operation."""
    lines = [path.read_text().split() for path in directory.glob(f"{operation}.{shape}.*.txt")]
    return max(int(field.split("=")[1]) for line in lines for field in line if field.startswith("compiled="))


def count_table(directory: Path) -> Iterable[str]:
    yield f"{'operation':<18}{'shape':<14}{'count':<17}{'old':>16}{'new':>16}{'change':>10}{'spread':>9}"
    for (operation, shape), arms in sorted(collect(directory).items()):
        jit = compiled(directory, operation, shape)
        mark = f"  MORE ({jit} ms of JIT)" if jit else "  MORE"
        for name in arms[BASELINE][0]:
            old = [counts.get(name, 0.0) for counts in arms[BASELINE]]
            new = [counts.get(name, 0.0) for counts in arms[CANDIDATE]]
            before, after, spread, more = compare(old, new)
            share = f"{100 * spread / before:.1f} %" if before else "-"
            yield (f"{operation:<18}{shape:<14}{name:<17}{number(before):>16}{number(after):>16}"
                   f"{percent(before, after):>10}{share:>9}{mark if more else ''}")


def scores(results: Sequence[Mapping]) -> dict[str, float]:
    """The score of each benchmark of one JMH result file."""
    found = {}
    for result in results:
        params = " ".join(value for name, value in sorted((result.get("params") or {}).items())
                          if name not in ("size", "versioning"))
        metric = result["primaryMetric"]
        profiled = (result.get("secondaryMetrics") or {}).get("gc.alloc.rate.norm")
        name = result["benchmark"].rsplit(".", 1)[-1]
        if profiled:
            found[f"{name} {params} [B/op]"] = profiled["score"] / result["measurementBatchSize"]
        else:
            found[f"{name} {params} [{metric['scoreUnit']}]"] = metric["score"]
    return found


def pair_table(directory: Path) -> Iterable[str]:
    arms: dict[str, dict[str, list[float]]] = {BASELINE: {}, CANDIDATE: {}}
    for arm, series in arms.items():
        names = [path for path in directory.glob(f"*-{arm}.json") if path.name.split("-")[0].isdigit()]
        for path in sorted(names) + sorted(directory.glob(f"alloc-{arm}.json")):
            for name, score in scores(json.loads(path.read_text())).items():
                series.setdefault(name, []).append(score)
    if set(arms[BASELINE]) != set(arms[CANDIDATE]) or not arms[BASELINE]:
        raise CountError(f"the arms in {directory} did not run the same benchmarks")
    yield "Medians of a trial run; they are no verdict."
    yield f"{'benchmark':<60}{'old':>14}{'new':>14}{'change':>10}"
    for name in sorted(arms[BASELINE]):
        before, after = median(arms[BASELINE][name]), median(arms[CANDIDATE][name])
        yield f"{name:<60}{before:>14,.2f}{after:>14,.2f}{percent(before, after):>10}"


def check_leg(path: Path) -> Iterable[str]:
    """Every warm-up iteration must run as many operations as a measured one. JMH's `-bs` sets the
    measured ones only, and then the first of them carries what the JIT compiler's warm-up allocates."""
    results = json.loads(path.read_text())
    if not results:
        raise CountError(f"{path} holds no benchmark")
    for result in results:
        warm = result["warmupBatchSize"] if result["warmupIterations"] else 0
        if warm < result["measurementBatchSize"]:
            raise CountError(f"{result['benchmark']} was measured after warm-up iterations of {warm} operations, "
                             f"not {result['measurementBatchSize']}: pass -wbs")
    return ()


def main(arguments: Sequence[str]) -> int:
    modes = {"--pairs": pair_table, "--leg": check_leg}
    mode = modes.get(arguments[0]) if arguments else None
    names = arguments[1:] if mode else arguments
    if len(names) != 1:
        print(__doc__, file=sys.stderr)
        return 2
    try:
        for line in (mode or count_table)(Path(names[0])):
            print(line)
    except (CountError, OSError, ValueError, KeyError) as error:
        print(f"node_history_counts: {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
