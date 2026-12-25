#!/usr/bin/env python3
"""Compare the vector widths of the engine's kernels, each ratio within one job (CONV-311).

    vector_width_report.py [--cases] measurements.txt [counts.txt ...]

The files hold the lines that `VectorWidthBenchmark` and `stepcount` print:

    TIME round case form nanoseconds
    BYTES case form bytes-per-call
    STEPS window instructions        the windows of a case are 2 * id (empty) and 2 * id + 1 (kernel)
    CASE id case form counted-calls  behind the two windows it names

A window is counted more than once, and other work of the JVM can only add to it, so the smallest count
of a window holds. The instructions of a call are those of its window less the smallest empty window of
the file, divided by the counted calls.

The reference of every ratio is the form with the widest vectors the processor has, because that is what
the engine runs. A ratio is the time of another form divided by the reference's time in the same round:
below 1 the other form is faster. A form **beats** the reference in a case when its ratio is at most
0.90 in every round, and **loses** when it is at least 1/0.90 in every round. No time is printed.

Each file with times is a job of its own, so given the times of several jobs on one kind of processor
the verdicts say what holds in every round of every job. The last file that counted a call holds.

The first table counts these cases for each kernel. `--cases` adds a table with every case: the ratios
as least-greatest over the rounds, the instructions of a call, and the bytes it allocates unless they
round to none.
"""

import sys

BEATS = 0.90
FORMS = ("loop", "scalar", "width128", "width256", "width512", "pinned128", "pinned256")


class Measurements:
    """What the lines say: times by (case, form) and (file, round), instructions and bytes by (case, form)."""

    def __init__(self):
        self.times, self.instructions, self.allocated, self.cases = {}, {}, {}, []
        self.files = 0

    def read(self, lines):
        self.files += 1
        windows, counted = {}, []
        for line in lines:
            fields = line.split()
            if len(fields) == 5 and fields[0] == "TIME":
                self._see(fields[2])
                self.times.setdefault((fields[2], fields[3]), {})[self.files, int(fields[1])] = float(fields[4])
            elif len(fields) == 4 and fields[0] == "BYTES":
                self._see(fields[1])
                self.allocated[fields[1], fields[2]] = float(fields[3])
            elif len(fields) == 3 and fields[0] == "STEPS":
                window, steps = int(fields[1]), int(fields[2])
                windows[window] = min(steps, windows.get(window, steps))
            elif len(fields) == 5 and fields[0] == "CASE":
                counted.append((2 * int(fields[1]) + 1, fields[2], fields[3], int(fields[4])))
        empty = min((steps for window, steps in windows.items() if window % 2 == 0), default=None)
        for window, case, form, calls in counted:
            if window in windows and empty is not None:
                self.instructions[case, form] = (windows[window] - empty) / calls

    def _see(self, case):
        if case not in self.cases:
            self.cases.append(case)

    def forms(self):
        """The measured forms, and the widest one that follows the processor."""
        measured = {form for _, form in [*self.times, *self.allocated, *self.instructions]}
        forms = [form for form in FORMS if form in measured]
        widths = [form for form in forms if form.startswith("width")]
        if not widths:
            raise ValueError("no form with vectors was measured")
        return forms, widths[-1]

    def ratios(self, case, form, reference):
        """The ratio to the reference in each round that measured both."""
        times, base = self.times.get((case, form), {}), self.times.get((case, reference), {})
        return [times[number] / base[number] for number in sorted(times) if number in base]


def verdict(ratios):
    """-1 when the form beats the reference in every round, 1 when it loses in every round, else 0."""
    if ratios and max(ratios) <= BEATS:
        return -1
    if ratios and min(ratios) >= 1 / BEATS:
        return 1
    return 0


def table(header, rows):
    """The lines of a Markdown table."""
    return ["| " + " | ".join(cells) + " |" for cells in (header, ["---"] * len(header), *rows)]


def summary(data):
    """One row for each kernel: how many cases each form beats the reference in, and loses."""
    forms, reference = data.forms()
    others = [form for form in forms if form != reference]
    kernels = {}
    for case in data.cases:
        kernels.setdefault(case.split("-")[0], []).append(case)
    header = ["kernel", "cases", *(f"{form} beats {reference} / loses" for form in others)]
    rows = []
    totals = {form: [0, 0] for form in others}
    for kernel, cases in kernels.items():
        cells = []
        for form in others:
            verdicts = [verdict(data.ratios(case, form, reference)) for case in cases]
            beats, loses = verdicts.count(-1), verdicts.count(1)
            totals[form][0] += beats
            totals[form][1] += loses
            cells.append(f"{beats} / {loses}")
        rows.append([kernel, str(len(cases)), *cells])
    rows.append(["**all**", str(len(data.cases)), *(f"**{beats} / {loses}**" for beats, loses in totals.values())])
    return table(header, rows)


def every_case(data):
    """One row for each case: ratio, instructions and allocated bytes of every form."""
    forms, reference = data.forms()
    rows = []
    for case in data.cases:
        cells = []
        for form in forms:
            parts = []
            ratios = data.ratios(case, form, reference)
            if ratios and form != reference:
                parts.append(f"{min(ratios):.2f}-{max(ratios):.2f}")
            if (case, form) in data.instructions:
                parts.append(f"{data.instructions[case, form]:.0f} i")
            if data.allocated.get((case, form), 0.0) > 0.5:
                parts.append(f"{data.allocated[case, form]:.0f} B")
            cells.append(", ".join(parts))
        rows.append([case, *cells])
    return table(["case", *forms], rows)


def main(arguments):
    detailed = "--cases" in arguments
    paths = [argument for argument in arguments if argument != "--cases"]
    if not paths:
        sys.exit(__doc__)
    data = Measurements()
    for path in paths:
        with open(path, encoding="utf-8", errors="replace") as source:
            data.read(source)
    print("\n".join(summary(data)))
    if detailed:
        print("\n" + "\n".join(every_case(data)))


if __name__ == "__main__":
    main(sys.argv[1:])
