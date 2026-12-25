"""Behavioural contracts for the HOT kernel benchmark's report. See CONV-310 and the module
documentation of bundles/sirix-benchmarks/scalar_ratios.py, which states that `<kernel>_scalar` of
the same round and the same parameters is a form's baseline."""
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

SCRIPT = (Path(__file__).resolve().parents[3] / 'bundles' / 'sirix-benchmarks' / 'scalar_ratios.py')
SPEC = importlib.util.spec_from_file_location('scalar_ratios', SCRIPT)
scalar_ratios = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(scalar_ratios)

PACKAGE = 'io.sirix.benchmark.HotPartialKeyKernelBenchmark'


def measurement(method, entries, score, allocated=None):
    """One JMH result row, as `-rf json` writes it."""
    row = {'benchmark': f'{PACKAGE}.{method}', 'params': {'entries': str(entries)},
           'primaryMetric': {'score': score}}
    if allocated is not None:
        row['secondaryMetrics'] = {'gc.alloc.rate.norm': {'score': allocated}}
    return row


def report(*rounds):
    """The Markdown lines for these rounds, read back from JMH result files."""
    with tempfile.TemporaryDirectory() as directory:
        paths = []
        for index, rows in enumerate(rounds):
            path = Path(directory) / f'round-{index + 1}.json'
            path.write_text(json.dumps(rows), encoding='utf-8')
            paths.append(path)
        return scalar_ratios.table([scalar_ratios.read(path) for path in paths])


def cell(lines, kernel, form):
    """The single measured cell of a form's row."""
    row = next(line for line in lines if line.startswith(f'| {kernel} | {form} |'))
    return row.split('|')[3].strip()


class RatioTest(unittest.TestCase):
    """Each round is a ratio against the baseline of that same round."""

    def test_a_form_is_the_ratio_to_its_own_rounds_scalar_form(self):
        lines = report(
            [measurement('subsetByte_scalar', 32, 4.0), measurement('subsetByte_vector128', 32, 2.0)],
            [measurement('subsetByte_scalar', 32, 10.0), measurement('subsetByte_vector128', 32, 5.0)])
        self.assertEqual('1.00 1.00', cell(lines, 'subsetByte', 'scalar'))
        self.assertEqual('0.50 0.50', cell(lines, 'subsetByte', 'vector128'))

    def test_the_baseline_is_the_same_number_of_entries(self):
        lines = report([measurement('subsetByte_scalar', 8, 4.0), measurement('subsetByte_scalar', 32, 10.0),
                        measurement('subsetByte_vector128', 32, 5.0)])
        row = next(line for line in lines if line.startswith('| subsetByte | vector128 |'))
        self.assertEqual(['', '0.50'], [field.strip() for field in row.split('|')[3:5]])


class MissingBaselineTest(unittest.TestCase):
    """A selection of benchmark methods need not contain a kernel's scalar form."""

    def test_a_round_without_the_scalar_form_contributes_no_ratio(self):
        lines = report(
            [measurement('subsetByte_scalar', 32, 4.0), measurement('subsetByte_vector128', 32, 2.0)],
            [measurement('subsetByte_vector128', 32, 5.0)])
        self.assertEqual('0.50', cell(lines, 'subsetByte', 'vector128'))

    def test_a_form_whose_kernel_has_no_baseline_at_all_is_still_reported(self):
        lines = report([measurement('subsetByte_vector128', 32, 2.0, allocated=64.0)])
        self.assertEqual('(64 B)', cell(lines, 'subsetByte', 'vector128'))

    def test_a_form_without_a_baseline_or_allocations_keeps_its_row(self):
        lines = report([measurement('subsetByte_vector128', 32, 2.0)])
        self.assertEqual('', cell(lines, 'subsetByte', 'vector128'))


class AllocationTest(unittest.TestCase):
    """The bytes a call allocates follow the ratios of the same cell."""

    def test_the_largest_measured_allocation_follows_the_ratios(self):
        lines = report(
            [measurement('subsetByte_scalar', 32, 4.0, allocated=0.0),
             measurement('subsetByte_vector128', 32, 2.0, allocated=48.0)],
            [measurement('subsetByte_scalar', 32, 4.0, allocated=0.0),
             measurement('subsetByte_vector128', 32, 2.0, allocated=64.0)])
        self.assertEqual('0.50 0.50 (64 B)', cell(lines, 'subsetByte', 'vector128'))
        self.assertEqual('1.00 1.00', cell(lines, 'subsetByte', 'scalar'))


if __name__ == '__main__':
    unittest.main()
