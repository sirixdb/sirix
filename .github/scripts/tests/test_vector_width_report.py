"""Behavioural contracts of the vector width report. See CONV-311 and the module documentation of
bundles/sirix-benchmarks/vector_width_report.py, which states the line format, the reference form and
what it takes for a form to beat it."""
import contextlib
import importlib.util
import io
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[3] / 'bundles' / 'sirix-benchmarks' / 'vector_width_report.py'
SPEC = importlib.util.spec_from_file_location('vector_width_report', SCRIPT)
vector_width_report = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(vector_width_report)


def times(case, **forms):
    """TIME lines of one case: a list of times, one a round, for each form."""
    return [f'TIME {number} {case} {form} {time}'
            for form, rounds in forms.items() for number, time in enumerate(rounds, 1)]


def report(*files, cases=False):
    """The printed lines for files with these lines."""
    with tempfile.TemporaryDirectory() as directory:
        paths = []
        for index, lines in enumerate(files):
            path = Path(directory) / f'{index}.txt'
            path.write_text('\n'.join(lines) + '\n', encoding='utf-8')
            paths.append(str(path))
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            vector_width_report.main((['--cases'] if cases else []) + paths)
    return printed.getvalue().splitlines()


def row(lines, name, *, last=False):
    """The cells of the row that starts with a name; the last such row when the case table is meant."""
    rows = [line for line in lines if line.startswith(f'| {name} |')]
    return [cell.strip() for cell in rows[-1 if last else 0].strip('|').split('|')][1:]


class ReferenceTest(unittest.TestCase):
    def test_the_widest_form_that_follows_the_processor_is_the_reference(self):
        lines = report(times('sum-7-a', loop=[9], width128=[4], width256=[2], width512=[2], pinned256=[2]))
        self.assertEqual('| kernel | cases | loop beats width512 / loses | width128 beats width512 / loses '
                         '| width256 beats width512 / loses | pinned256 beats width512 / loses |', lines[0])

    def test_a_processor_with_narrow_vectors_is_compared_with_its_own_width(self):
        lines = report(times('sum-7-a', loop=[1], width128=[4]))
        self.assertEqual('| kernel | cases | loop beats width128 / loses |', lines[0])
        self.assertEqual(['1', '1 / 0'], row(lines, 'sum'))

    def test_measurements_without_a_vector_form_are_refused(self):
        with self.assertRaisesRegex(ValueError, 'no form with vectors'):
            report(times('sum-7-a', loop=[1]))


class VerdictTest(unittest.TestCase):
    def test_a_form_beats_the_reference_only_when_it_does_so_in_every_round(self):
        lines = report(times('every-7-a', width128=[90, 50], width256=[100, 100])
                       + times('once-7-a', width128=[50, 91], width256=[100, 100]))
        self.assertEqual(['1', '1 / 0'], row(lines, 'every'))
        self.assertEqual(['1', '0 / 0'], row(lines, 'once'))

    def test_a_form_loses_only_when_it_does_so_in_every_round(self):
        lines = report(times('every-7-a', width128=[112, 200], width256=[100, 100])
                       + times('once-7-a', width128=[200, 111], width256=[100, 100]))
        self.assertEqual(['1', '0 / 1'], row(lines, 'every'))
        self.assertEqual(['1', '0 / 0'], row(lines, 'once'))

    def test_a_ratio_uses_the_reference_of_the_same_round(self):
        # The machine is ten times slower in the second round; the ratio of the forms is the same.
        lines = report(times('sum-7-a', width128=[8, 80], width256=[10, 100]), cases=True)
        self.assertEqual(['0.80-0.80', ''], row(lines, 'sum-7-a'))

    def test_a_round_without_the_reference_gives_no_ratio(self):
        lines = report(['TIME 1 sum-7-a width128 8', 'TIME 1 sum-7-a width256 10', 'TIME 2 sum-7-a width128 99'],
                       cases=True)
        self.assertEqual(['0.80-0.80', ''], row(lines, 'sum-7-a'))

    def test_the_cases_of_a_kernel_and_of_all_kernels_add_up(self):
        lines = report(times('sum-7-a', width128=[1], width256=[10]) + times('sum-8-a', width128=[1], width256=[10])
                       + times('scan-7-a', width128=[20], width256=[10]))
        self.assertEqual(['2', '2 / 0'], row(lines, 'sum'))
        self.assertEqual(['1', '0 / 1'], row(lines, 'scan'))
        self.assertEqual(['3', '**2 / 1**'], row(lines, '**all**'))


class CountTest(unittest.TestCase):
    COUNTS = ['STEPS 6 100', 'STEPS 7 5000', 'STEPS 6 900', 'STEPS 7 300', 'BYTES sum-7-a width128 48.0',
              'CASE 3 sum-7-a width128 2', 'BYTES sum-7-a width256 0.02']

    def test_instructions_are_those_of_a_call_without_the_empty_window(self):
        # Of the two passes the smaller count of each window holds.
        lines = report(times('sum-7-a', width128=[8], width256=[10]), self.COUNTS, cases=True)
        self.assertEqual(['0.80-0.80, 100 i, 48 B', ''], row(lines, 'sum-7-a'))

    def test_the_smallest_empty_window_of_the_file_is_the_cost_of_the_marks(self):
        scan = ['STEPS 2 40', 'STEPS 3 240', 'BYTES scan-7-a width256 0', 'CASE 1 scan-7-a width256 2']
        lines = report([*scan, *self.COUNTS], cases=True)
        self.assertEqual(['130 i, 48 B', ''], row(lines, 'sum-7-a'))
        self.assertEqual(['', '100 i'], row(lines, 'scan-7-a'))

    def test_a_case_without_both_windows_has_no_instructions(self):
        for steps in ('STEPS 7 300', 'STEPS 6 100'):
            with self.subTest(steps=steps):
                lines = report([steps, 'BYTES sum-7-a width256 0', 'CASE 3 sum-7-a width256 2'], cases=True)
                self.assertEqual([''], row(lines, 'sum-7-a'))

    def test_windows_of_one_file_do_not_reach_into_the_next(self):
        lines = report(['STEPS 6 100', 'STEPS 7 300', 'BYTES sum-7-a width128 0'],
                       ['CASE 3 sum-7-a width256 2', 'BYTES sum-7-a width256 0'], cases=True)
        self.assertEqual(['', ''], row(lines, 'sum-7-a'))

    def test_counts_without_times_are_reported(self):
        lines = report(self.COUNTS, cases=True)
        self.assertEqual(['1', '0 / 0'], row(lines, 'sum'))
        self.assertEqual(['100 i, 48 B', ''], row(lines, 'sum-7-a'))


class OutputTest(unittest.TestCase):
    def test_no_time_is_printed(self):
        printed = '\n'.join(report(times('sum-7-a', width128=[12345], width256=[23456]), cases=True))
        self.assertNotIn('12345', printed)
        self.assertNotIn('23456', printed)

    def test_the_case_table_is_printed_on_request_only(self):
        measured = times('sum-7-a', width128=[1], width256=[1])
        self.assertFalse([line for line in report(measured) if line.startswith('| case |')])
        self.assertEqual(['| case | width128 | width256 |'],
                         [line for line in report(measured, cases=True) if line.startswith('| case |')])

    def test_other_output_of_the_runs_is_ignored(self):
        noise = ['WARNING: TIME flies', 'PREFERRED 256', 'SINK 12', '']
        self.assertEqual(report(times('sum-7-a', width256=[1])), report(noise + times('sum-7-a', width256=[1])))

    def test_a_call_without_files_explains_the_use(self):
        with self.assertRaisesRegex(SystemExit, 'vector_width_report.py'):
            vector_width_report.main(['--cases'])


if __name__ == '__main__':
    unittest.main()
