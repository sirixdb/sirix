"""CONV-208 and CONV-209: a deciding result is confirmed alone, a refused download is repeated.

Written from the rules in MUTATION_DISPOSITIONS.md. PIT is a stand-in that leaves what the lane's
agent leaves; LoneConfirmationTest shows the same with the real one.
"""
import contextlib
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from test_pr_mutation_dispositions import (MUTATOR, DESCRIPTION, SOURCE, entry, lane, lane_report,
                                           mutant, mutation, states)
from test_pr_mutation_parts import CHANGED, CORE, checkout, verdict

LEFT_BEHIND = 'a.FooTest.[test:leavesAnEncoder()]'
OWN = 'a.FooTest.[test:seesTheFault()]'
REPORT = '{}/report/mutations.xml'


def ends(status, killing=''):
    """The second result of every deciding mutant of `lane`: that of line 11."""
    return lambda first: mutant(status, 11, killing=killing)


def module(results):
    only, = results['modules']
    return only


# @Verifies("CONV-208")
class ConfirmationTest(unittest.TestCase):

    def test_a_survivor_that_dies_alone_is_killed(self):
        with lane() as work:
            code, results, summary = work.run([mutant('SURVIVED', 11)], alone=ends('KILLED', OWN))
            result = module(results)
            self.assertEqual((code, result['state'], result['changed']['failing']), (0, 'complete', []))
            self.assertEqual((result['changed']['killed'], result['changed']['survived']), (1, 0))
            self.assertEqual((result['killed'], result['survived'], result['detected']), (1, 0, 1))
            self.assertEqual(result['confirmations'], [{
                'mutant': f'a.Foo | run | 11 | {DESCRIPTION}', 'indexes': [7],
                'why': 'survived without an entry', 'first': 'SURVIVED', 'first_test': None,
                'alone': 'KILLED', 'alone_test': OWN, 'confirmed': True}])
            self.assertIn(f'| first: SURVIVED | alone: KILLED by {OWN}\n', summary)
            self.assertIn('fresh test JVM (CONV-208): 1. Other result alone: 1. Not confirmed: 0.',
                          summary)

    def test_an_equivalent_mutant_killed_by_an_earlier_one_keeps_its_entry(self):
        with lane() as work:
            code, results, summary = work.run([mutant('KILLED', 11, killing=LEFT_BEHIND)],
                                              head=entry(), alone=ends('SURVIVED'))
            result = module(results)
            self.assertEqual((code, states(results), result['state']), (0, ['accepted'], 'complete'))
            self.assertEqual((result['changed']['killed'], result['changed']['survived']), (0, 1))
            self.assertEqual(len(result['changed']['dispositioned_equivalent']), 1)
            self.assertEqual(result['confirmations'][0]['why'], 'killed in spite of an equivalent entry')
            self.assertIn(f'| first: KILLED by {LEFT_BEHIND} | alone: SURVIVED\n', summary)

    def test_a_result_that_stays_the_same_decides_as_before(self):
        with lane() as work:
            code, results, _ = work.run([mutant('SURVIVED', 11)], alone=ends('SURVIVED'))
            self.assertEqual((code, module(results)['changed']['failing'][0]['reason']),
                             (1, 'no disposition entry'))
        with lane() as work:
            code, results, _ = work.run([mutant('KILLED', 11, killing=LEFT_BEHIND)], head=entry(),
                                        alone=ends('KILLED', OWN))
            self.assertEqual((code, states(results)), (1, ['contradicted']))
            # The test named is the one of the result that counts.
            self.assertTrue(results['dispositions']['entries'][0]['action'].startswith(OWN))

    def test_pits_own_report_keeps_the_first_result(self):
        with lane() as work:
            work.run([mutant('SURVIVED', 11)], alone=ends('KILLED', OWN))
            report = (work.output / REPORT.format(CORE)).read_text()
            self.assertEqual(report, '<mutations>' + mutant('SURVIVED', 11) + '</mutations>')

    def test_without_a_result_that_confirms_the_module_is_in_error(self):
        others = ('TIMED_OUT', 'MEMORY_ERROR', 'RUN_ERROR', 'NO_COVERAGE', 'NON_VIABLE', 'STARTED')
        seconds = {None: lambda first: None, **{status: ends(status) for status in others}}
        for first, head in (('SURVIVED', None), ('KILLED', entry())):
            for status, alone in seconds.items():
                with self.subTest(first=first, alone=status), lane() as work:
                    code, results, summary = work.run([mutant(first, 11)], head=head, alone=alone)
                    result = module(results)
                    self.assertEqual((code, result['state']), (1, 'error'))
                    self.assertEqual(list(result['completion_rejections']), ['unconfirmed'])
                    self.assertIn('a.Foo | run | 11', result['error'])
                    self.assertIn(status or 'no second result', result['error'])
                    self.assertEqual(result['detected'], 0)
                    self.assertEqual(result['changed']['dispositioned_equivalent'], [])
                    self.assertEqual(len(result['changed']['failing']), 1)
                    self.assertNotIn('contradicted', states(results))
                    self.assertEqual(result['confirmations'][0]['alone'], status)
                    self.assertIn(f'| first: {first} | alone: {status or "no result"}\n', summary)

    def test_a_run_stopped_while_it_confirms_keeps_the_second_results_it_has(self):
        mutants = [mutant('SURVIVED', 11), mutant('SURVIVED', 11, indexes=(9,))]
        written = {mutants[0]: mutant('KILLED', 11, killing=OWN), mutants[1]: None}
        with lane() as work:
            code, results, _ = work.run(mutants, alone=written.get, timed_out=True)
            result = module(results)
            self.assertEqual((code, result['state']), (1, 'timed out'))
            self.assertEqual([value['confirmed'] for value in result['confirmations']], [True, False])
            self.assertEqual(len(result['changed']['failing']), 1)
            self.assertIn('CONV-208', result['changed']['failing'][0]['reason'])

    def test_a_run_stopped_before_it_confirms_lets_no_first_result_decide(self):
        # PIT has not written its report yet, so the first results come from the result stream.
        for first, head in (('SURVIVED', None), ('KILLED', entry())):
            with self.subTest(first=first), lane() as work:
                code, results, summary = work.run([], head=head, report=False, timed_out=True,
                                                  stream=[mutant(first, 11)], alone=lambda record: None)
                result = module(results)
                self.assertEqual((code, result['state'], result['detected']), (1, 'timed out', 0))
                self.assertNotIn('contradicted', states(results))
                self.assertIn('CONV-208', result['changed']['failing'][0]['reason'])
                self.assertIn(f'| first: {first} | alone: no result\n', summary)

    def test_a_second_record_torn_by_the_kill_confirms_nothing(self):
        with lane() as work:
            code, results, _ = work.run([mutant('SURVIVED', 11)], timed_out=True,
                                        alone=lambda first: mutant('KILLED', 11)[:-20])
            self.assertEqual((code, module(results)['confirmations'][0]['alone']), (1, None))

    def test_every_other_mutant_keeps_its_first_result(self):
        # A second record of a mutant whose first result does not decide changes nothing, and a
        # mutant that is killed without an entry is one of them: the lane cannot see why it died.
        kept = [('KILLED', None), ('SURVIVED', entry()), ('NO_COVERAGE', None), ('TIMED_OUT', None),
                ('TIMED_OUT', entry()), ('SURVIVED', entry('killed-out-of-lane')),
                ('KILLED', entry('killed-out-of-lane'))]
        for status, head in kept:
            with self.subTest(status=status, head=head), lane() as work:
                decides = mutant('SURVIVED', 11, indexes=(9,))
                other = mutant('SURVIVED' if status != 'SURVIVED' else 'KILLED', 11)
                _, results, _ = work.run(
                    [mutant(status, 11), decides], head=head,
                    alone=lambda first: mutant('KILLED', 11, indexes=(9,)) + '\n' + other)
                result = module(results)
                self.assertEqual([value['indexes'] for value in result['confirmations']], [[9]])
                statuses = {'KILLED': 1}
                statuses[status] = statuses.get(status, 0) + 1
                self.assertEqual(result['statuses'], dict(sorted(statuses.items())))

    def test_the_agent_gets_the_identity_and_kind_of_every_valid_entry(self):
        with lane() as work:
            asked = []
            work.run([mutant('SURVIVED', 11, indexes=(7, 8))],
                     head=entry(indexes=[7, 8]) + entry('killed-out-of-lane', indexes=[9]),
                     alone=asked.append)
            lines = (work.output / CORE / mutation.ENTRY_KINDS_FILE).read_text()
            fields = f'a.Foo\trun\t(I)Z\t{MUTATOR}'
            self.assertEqual(lines, f'equivalent\t{fields}\t7 8\t{DESCRIPTION}\n'
                                    f'killed-out-of-lane\t{fields}\t9\t{DESCRIPTION}\n')
            self.assertEqual(asked, [])

    def test_an_invalid_dispositions_file_holds_no_entry(self):
        with lane() as work:
            code, results, _ = work.run(
                [mutant('SURVIVED', 11), mutant('KILLED', 11, indexes=(9,))],
                head=entry() + entry(indexes=[9]) + entry(indexes=['x']))
            self.assertEqual((work.output / CORE / mutation.ENTRY_KINDS_FILE).read_text(), '')
            self.assertEqual([value['first'] for value in module(results)['confirmations']],
                             ['SURVIVED'])
            self.assertEqual(code, 1)

    def test_second_results_of_an_earlier_run_confirm_nothing(self):
        with lane() as work:
            stale = work.output / CORE / mutation.CONFIRMATIONS_FILE
            stale.parent.mkdir()
            stale.write_text(mutant('KILLED', 11, killing=OWN) + '\n')
            with patch('test_pr_mutation_dispositions.run_alone'):
                code, results, _ = work.run([mutant('SURVIVED', 11)])
            self.assertEqual((code, module(results)['state']), (1, 'error'))

    def test_the_lane_asks_for_it_and_the_full_scope_report_does_not(self):
        with lane() as work, patch.object(mutation, 'analysis_scope', return_value={
                'targets': ['a.Foo'], 'tests': ['a.FooTest*']}):
            directory = work.output / CORE
            directory.mkdir()
            lane_command, report_command = (
                mutation.prepare_analysis(work.root, directory, CORE, [SOURCE], {},
                                          index={('a', 'Foo.java'): {11}}, restrict=restrict)
                for restrict in (True, False))
            argument = f'-PprMutationEntriesFile={directory / mutation.ENTRY_KINDS_FILE}'
            self.assertIn(argument, lane_command)
            self.assertFalse([value for value in report_command if 'EntriesFile' in value])

    def test_the_parts_and_their_judge_come_to_the_undivided_result(self):
        mutants = [('SURVIVED', 11, 'Foo', 7), ('KILLED', 12, 'Foo', 9), ('SURVIVED', 20, 'Other', 5)]
        swapped = {'SURVIVED': 'KILLED', 'KILLED': 'SURVIVED'}

        def other(first):
            status = 'KILLED' if "status='KILLED'" in first else 'SURVIVED'
            return first.replace(f"status='{status}'", f"status='{swapped[status]}'")
        with checkout() as work:
            work.mutants, work.alone = mutants, other
            head = entry(indexes=[9])
            whole = work.whole(CHANGED, head=head)
            work.analyse(CHANGED, head=head)
            divided = work.judge(CHANGED, head=head)
            self.assertEqual(verdict(divided), verdict(whole))
            self.assertEqual((divided[0], states(divided[1])), (0, ['accepted']))
            self.assertEqual(sorted((value['first'], value['alone'])
                                    for part in divided[1]['modules'] for value in part['confirmations']),
                             [('KILLED', 'SURVIVED'), ('SURVIVED', 'KILLED'), ('SURVIVED', 'KILLED')])

    def test_the_judge_refuses_a_part_that_lost_its_second_results(self):
        with checkout() as work:
            work.mutants = [('SURVIVED', 11, 'Foo', 7)]
            work.alone = lambda first: first.replace("'SURVIVED'", "'KILLED'")
            work.analyse(CHANGED)
            self.assertEqual(work.judge(CHANGED)[0], 0)
            for path in work.evidence.glob(f'*/{CORE}/{mutation.CONFIRMATIONS_FILE}'):
                path.unlink()
            code, results, _ = work.judge(CHANGED, job='again')
            self.assertEqual(code, 1)
            self.assertIn('error', [part['state'] for part in results['modules']])

    def test_the_summary_is_bounded_escaped_and_shows_the_undecided_first(self):
        value = {'mutant': '<b>|x', 'indexes': [1], 'why': '', 'first': 'SURVIVED',
                 'first_test': None, 'alone': 'SURVIVED', 'alone_test': None, 'confirmed': True}
        many = [value] * mutation.SUMMARY_MUTANT_LIMIT + [
            {**value, 'alone': 'KILLED', 'alone_test': 'changed'},
            {**value, 'alone': None, 'mutant': 'missing', 'confirmed': False}]
        lines = mutation.format_confirmations({'confirmations': many})
        shown = [line for line in lines if line.startswith('- ')]
        self.assertEqual(len(shown), mutation.SUMMARY_MUTANT_LIMIT + 1)
        self.assertIn('missing', shown[0])
        self.assertIn('KILLED by changed', shown[1])
        self.assertTrue(shown[2].startswith('- &lt;b&gt;&#124;x | indexes [1]'))
        self.assertIn('results.json', shown[-1])
        self.assertIn('102. Other result alone: 1. Not confirmed: 1.', lines[0])
        self.assertEqual(mutation.format_confirmations({'confirmations': []}), [])
        self.assertNotIn('- Remaining entries: see `results.json`.',
                         mutation.format_confirmations({'confirmations': many[2:]}))

    def test_a_local_check_counts_the_second_results_of_the_artifact(self):
        for first, second, kept in (('SURVIVED', 'KILLED', 'KILLED'), ('KILLED', 'SURVIVED', 'SURVIVED'),
                                    ('SURVIVED', 'TIMED_OUT', mutation.NOT_CONFIRMED)):
            with self.subTest(first=first, second=second), lane() as work:
                report = lane_report(work.root, [mutant(first, 11), mutant('SURVIVED', 11, indexes=(9,))])
                (report.parent.parent / mutation.CONFIRMATIONS_FILE).write_text(
                    mutant(second, 11, killing=OWN if second == 'KILLED' else '') + '\n')
                loaded, = mutation.load_evidence([report], [], {('a', 'Foo.java'): {11}})
                self.assertEqual([(record['status'], record['detected']) for record in loaded.records],
                                 [(kept, kept == 'KILLED'), ('SURVIVED', False)])


REFUSED = ("> Could not GET 'https://repo.maven.apache.org/maven2/a.jar'.\n"
           '   > Received status code {} from server: Too Many Requests\n')
STARTED = '12:00:00 PM PIT >> INFO : Verbosity is DEFAULT\n'


class Clock:
    """Time that only the pauses and the attempts of the lane move."""

    def __init__(self):
        self.now, self.pauses = 1000.0, []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.pauses.append(seconds)
        self.now += seconds


# @Verifies("CONV-209")
class RefusedDownloadTest(unittest.TestCase):

    @contextlib.contextmanager
    def attempts(self, logs, seconds=5):
        """`logs`: what each attempt writes; None is one that succeeds."""
        clock, left = Clock(), []
        with tempfile.TemporaryDirectory() as temp:
            log = Path(temp) / CORE / 'pitest.log'
            log.parent.mkdir()
            remaining = iter(logs)

            def execute(command, root, path, timeout):
                left.append(timeout)
                clock.now += seconds
                text = next(remaining)
                path.write_text(text or STARTED)
                return 0 if text is None else 1
            with patch.object(mutation, 'execute', side_effect=execute), \
                 patch.object(mutation.time, 'sleep', clock.sleep), \
                 patch.object(mutation.time, 'monotonic', clock.monotonic), \
                 contextlib.redirect_stdout(None):
                yield clock, log, left

    def analyse(self, clock, log, budget=9000):
        result = {}
        mutation.execute_pit(['gradlew'], log.parent, log, clock.now + budget, budget, result)
        return result

    def test_a_refused_download_is_repeated_after_growing_pauses(self):
        for status in (429, 500, 502, 503, 504):
            with self.subTest(status=status), \
                 self.attempts([REFUSED.format(status)] * 2 + [None]) as (clock, log, left):
                self.assertEqual(self.analyse(clock, log), {'downloads_refused': 2})
                self.assertEqual(len(clock.pauses), 2)
                self.assertLess(clock.pauses[0], clock.pauses[1])
                # The pauses count into the time budget of the analysis.
                self.assertEqual(left[-1], 9000 - sum(clock.pauses) - 2 * 5)
                self.assertEqual([path.read_text() for path in sorted(log.parent.glob('pitest-refused-*'))],
                                 [REFUSED.format(status)] * 2)
                self.assertEqual(log.read_text(), STARTED)

    def test_it_gives_up_after_ten_minutes_of_pauses(self):
        with self.attempts([REFUSED.format(429)] * 50) as (clock, log, left):
            with self.assertRaisesRegex(ValueError, 'refused a download'):
                self.analyse(clock, log)
            self.assertEqual(clock.pauses, sorted(set(clock.pauses)))
            self.assertLessEqual(sum(clock.pauses), 600)
            self.assertEqual(len(left), len(clock.pauses) + 1)
            self.assertTrue(log.exists())

    def test_a_log_that_is_not_text_throughout_still_shows_the_refusal(self):
        with tempfile.TemporaryDirectory() as temp:
            log = Path(temp) / 'pitest.log'
            log.write_bytes(b'\xff\xfe\n' + REFUSED.format(429).encode())
            self.assertTrue(mutation.download_refused(log))

    def test_any_other_failure_fails_at_once(self):
        for text in (REFUSED.format(404), REFUSED.format(403), 'FAILURE: compilation failed\n',
                     STARTED + REFUSED.format(503), REFUSED.format(503) + STARTED):
            with self.subTest(text=text), self.attempts([text, None]) as (clock, log, left):
                with self.assertRaisesRegex(ValueError, 'PIT exited 1; see sirix-core/pitest.log$'):
                    self.analyse(clock, log)
                self.assertEqual((len(left), clock.pauses), (1, []))

    def test_a_pause_that_does_not_fit_into_the_budget_is_not_taken(self):
        with self.attempts([REFUSED.format(429)] * 9) as (clock, log, left):
            with self.assertRaisesRegex(ValueError, 'refused a download'):
                self.analyse(clock, log, budget=mutation.DOWNLOAD_PAUSES[0] + 5)
            self.assertEqual((len(left), clock.pauses), (1, []))

    def test_an_attempt_that_runs_out_of_time_is_not_repeated(self):
        with self.attempts([]) as (clock, log, _), \
             patch.object(mutation, 'execute', side_effect=subprocess.TimeoutExpired('x', 1)) as run:
            with self.assertRaises(subprocess.TimeoutExpired):
                self.analyse(clock, log)
            self.assertEqual((run.call_count, clock.pauses), (1, []))
            with self.assertRaises(subprocess.TimeoutExpired):
                self.analyse(clock, log, budget=0)
            self.assertEqual(run.call_count, 1)

    def test_a_part_reports_the_refusals_and_never_passes_without_its_analysis(self):
        for refused, code, state in ((1, 0, 'complete'), (50, 1, 'error')):
            with self.subTest(refused=refused), checkout() as work:
                work.mutants = [('KILLED', 11, 'Foo', 7)]
                left = [refused]
                analysed = work.pit

                def pit(command, root, log, timeout):
                    if left[0]:
                        left[0] -= 1
                        log.write_text(REFUSED.format(429))
                        return 1
                    return analysed(command, root, log, timeout)
                work.pit = pit
                with patch.object(mutation.time, 'sleep'), contextlib.redirect_stdout(None), \
                     patch.object(mutation, 'DOWNLOAD_PAUSES', (1, 2)):
                    work.analyse({SOURCE: [11]})
                outcome = work.judge({SOURCE: [11]})
                self.assertEqual((outcome[0], module(outcome[1])['state']), (code, state))
                times = module(outcome[1])['downloads_refused']
                self.assertEqual(times, min(refused, 3))
                self.assertIn(f'refused a download {times} time(s)', outcome[2])
                recorded = json.loads((work.evidence / 'pr-mutation-part-1/results.json').read_text())
                self.assertEqual(module(recorded)['downloads_refused'], times)


if __name__ == '__main__':
    unittest.main()
