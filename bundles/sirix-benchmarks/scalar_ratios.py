#!/usr/bin/env python3
"""Print each form of a kernel as a ratio to the kernel's scalar form, round by round.

    scalar_ratios.py round-1.json round-2.json round-3.json

Each argument is one JMH result file (``-rf json``) of one round on one machine. A benchmark method
is named ``<kernel>_<form>``, and ``<kernel>_scalar`` of the same round and parameters is the
baseline. The output is a Markdown table: the ratio of every round, below 1 where the form is
faster, and the bytes a call allocates if the run had ``-prof gc``. A shared machine is noisy, so
only the ratios of one run compare, and no time is printed. A round that measured a form but not its
kernel's scalar form contributes no ratio, so a selection of benchmarks without a baseline is still
reported with its allocations.
"""

import json
import sys


def read(path):
    """Map (kernel, form, entries) to (time per call, allocated bytes per call or None)."""
    results = {}
    with open(path, encoding="utf-8") as source:
        for row in json.load(source):
            kernel, form = row["benchmark"].rsplit(".", 1)[1].split("_")
            allocation = row.get("secondaryMetrics", {}).get("gc.alloc.rate.norm")
            results[kernel, form, int(row["params"]["entries"])] = (
                row["primaryMetric"]["score"], None if allocation is None else allocation["score"])
    return results


def table(rounds):
    """The Markdown rows of all kernels and forms over the given rounds."""
    entries = sorted({key[2] for results in rounds for key in results})
    lines = ["| kernel | form | " + " | ".join(f"{count} entries" for count in entries) + " |",
             "| --- | --- |" + " --- |" * len(entries)]
    names = dict.fromkeys((kernel, form) for results in rounds for kernel, form, _ in results)
    for kernel, form in names:
        cells = []
        for count in entries:
            measured = [results for results in rounds if (kernel, form, count) in results]
            ratios = [f"{results[kernel, form, count][0] / results[kernel, 'scalar', count][0]:.2f}"
                      for results in measured if (kernel, "scalar", count) in results]
            allocated = [results[kernel, form, count][1] for results in measured]
            bytes_per_call = max((figure for figure in allocated if figure is not None), default=None)
            cells.append(" ".join(ratios + ([] if bytes_per_call is None or bytes_per_call < 0.5
                                            else [f"({bytes_per_call:.0f} B)"])))
        lines.append(f"| {kernel} | {form} | " + " | ".join(cells) + " |")
    return lines


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    print("\n".join(table([read(path) for path in sys.argv[1:]])))
