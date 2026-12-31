"""A class PIT cannot instrument is named as not measured (spec/CONV-conventions.md, CONV-205).

PIT reports every mutant of such a class as not covered, whatever the tests do; only its log and the
record of the lane's agent tell that apart from a line no test reaches.
"""
import tempfile
import unittest
from pathlib import Path

from test_pr_mutation_dispositions import (census_record, class_file, entry,
                                           lane, mutant, mutation)
from test_pr_mutation_parts import CHANGED, checkout

MINION = '6:48:06 PM PIT >> INFO : MINION : '
CAUSE = 'org.pitest.reloc.asm.LimitExceededException: Too many operations'


def failure(name, cause=CAUSE):
    """What PIT logged for SirixVectorizedExecutor in the lane, with another class name."""
    return (f'6:48:06 PM PIT >> INFO : Sent tests to minion\n'
            f'{MINION}RuntimeException while transforming  {name.replace(".", "/")}\n'
            f'{MINION}{cause}\n'
            f'{MINION}\tat org.pitest.reloc.asm.ComputeLimits.checkNewOperations(ComputeLimits.java:92)\n'
            f'{MINION}\tat org.pitest.coverage.CoverageTransformer.transform(CoverageTransformer.java:32)\n'
            '6:49:17 PM PIT >> INFO : Calculated coverage in 71 seconds.\n')


# @Verifies("CONV-205")
class UninstrumentedClassTest(unittest.TestCase):

    def test_its_lines_are_not_measured_instead_of_not_covered(self):
        with lane() as work:
            code, results, summary = work.run(
                [mutant('NO_COVERAGE', 11), mutant('SURVIVED', 5, klass='a.b.Baz', source='Baz.java')],
                baz_changed=(5,), targets=('a.Foo', 'a.b.Baz'), log_text=failure('a.Foo'))
        module, = results['modules']
        self.assertEqual((code, module['state']), (1, 'not measured'))
        self.assertIn(f'a.Foo ({CAUSE})', module['error'])
        self.assertIn('## sirix-core: not measured', summary)
        self.assertIn(f'a.Foo ({CAUSE})', summary)
        self.assertEqual(module['uninstrumented'], {'a.Foo': {'reason': CAUSE, 'changed_lines': [11]}})
        # The other class keeps its own status; nothing of a.Foo is counted or listed.
        self.assertEqual((module['changed']['total'], module['changed']['no_coverage']), (1, 0))
        self.assertEqual(len(module['changed']['failing']), 1)
        self.assertIn('a.b.Baz', module['changed']['failing'][0]['mutant'])

    def test_a_run_whose_other_mutants_are_all_killed_is_still_red(self):
        for mutants in ([], [mutant('NO_COVERAGE', 11)],
                        [mutant('NO_COVERAGE', 11), mutant('KILLED', 5, klass='a.b.Baz', source='Baz.java')]):
            with self.subTest(mutants=len(mutants)), lane() as work:
                code, results, summary = work.run(mutants, baz_changed=(5,), targets=('a.Foo', 'a.b.Baz'),
                                                  census=[census_record(21)], log_text=failure('a.Foo'))
                self.assertEqual((code, results['modules'][0]['state']), (1, 'not measured'))
                self.assertNotIn('cannot read', summary)

    def test_the_same_statuses_without_the_message_stay_uncovered_lines(self):
        for log in (None, '', 'RuntimeException while transforming\n', '6:49:17 PM PIT >> INFO : done\n'):
            with self.subTest(log=log), lane() as work:
                code, results, _ = work.run([mutant('NO_COVERAGE', 11)], log_text=log)
                module, = results['modules']
                self.assertEqual((code, module['state']), (1, 'complete'))
                self.assertEqual(module['changed']['no_coverage'], 1)
                self.assertNotIn('uninstrumented', module)

    def test_the_agents_record_decides_when_pits_message_is_lost(self):
        # A test that replaces System.err takes PIT's message with it; the agent's record remains.
        with lane() as work:
            code, results, summary = work.run([mutant('NO_COVERAGE', 11)], log_text='no message\n',
                                              record=f'a.Foo\t{CAUSE}\na.Foo\t{CAUSE}\n')
        module, = results['modules']
        self.assertEqual((code, module['state']), (1, 'not measured'))
        self.assertEqual(summary.count(f'a.Foo ({CAUSE})'), 1)

    def test_a_record_of_an_earlier_run_is_not_read(self):
        with lane() as work:
            work.run([mutant('NO_COVERAGE', 11)], record=f'a.Foo\t{CAUSE}\n')
            code, results, _ = work.run([mutant('KILLED', 11)])
        self.assertEqual((code, results['modules'][0]['state']), (0, 'complete'))

    def test_a_class_without_a_changed_line_is_recorded_and_does_not_fail_the_run(self):
        with lane() as work:
            code, results, summary = work.run([mutant('KILLED', 11)], targets=('a.Foo', 'a.b.Baz'),
                                              log_text=failure('a.b.Baz'))
        module, = results['modules']
        self.assertEqual((code, module['state']), (0, 'complete'))
        self.assertEqual(module['uninstrumented'], {'a.b.Baz': {'reason': CAUSE, 'changed_lines': []}})

    def test_a_class_whose_compiled_form_is_missing_counts_as_changed(self):
        with lane() as work:
            code, results, _ = work.run([mutant('KILLED', 11)], log_text=failure('a.Gone'))
        module, = results['modules']
        self.assertEqual((code, module['state']), (1, 'not measured'))
        self.assertIn('a.Gone', module['error'])

    def test_every_class_and_reason_is_named_once(self):
        other = 'org.pitest.reloc.asm.LimitExceededException: Too many allocated bytes'
        with lane() as work:
            _, results, _ = work.run([], baz_changed=(5,), targets=('a.Foo', 'a.b.Baz'),
                                     log_text=failure('a.b.Baz', other) + failure('a.Foo') + failure('a.Foo'))
        error = results['modules'][0]['error']
        self.assertEqual(error.count(f'a.Foo ({CAUSE}); a.b.Baz ({other}), '), 1)

    def test_a_log_that_ends_with_the_message_still_names_the_class(self):
        with lane() as work:
            _, results, _ = work.run([], log_text=failure('a.Foo').partition(f'{MINION}{CAUSE}')[0])
        self.assertEqual(results['modules'][0]['uninstrumented'],
                         {'a.Foo': {'reason': '', 'changed_lines': [11]}})

    def test_a_killed_run_keeps_its_deadline_and_names_the_class(self):
        with lane() as work:
            code, results, _ = work.run(
                [], report=False, timed_out=True, log_text=failure('a.Foo'), baz_changed=(5,),
                targets=('a.Foo', 'a.b.Baz'),
                stream=[mutant('NO_COVERAGE', 11), mutant('KILLED', 5, klass='a.b.Baz', source='Baz.java')])
        module, = results['modules']
        self.assertEqual((code, module['state']), (1, 'timed out'))
        self.assertIn('module execution share exceeded', module['error'])
        self.assertIn('a.Foo', module['error'])
        self.assertEqual((module['changed']['total'], module['changed']['killed']), (1, 1))

    def test_no_disposition_is_judged_against_its_statuses(self):
        # The entry's mutant is in no report. Of a measured class that proves the entry stale.
        old = entry(method='other', descriptor='()V')
        for log, state in ((None, 'stale'), (failure('a.Foo'), 'not judged')):
            with self.subTest(state=state), lane() as work:
                _, results, _ = work.run([mutant('NO_COVERAGE', 11)], head=old, base=old, log_text=log)
                self.assertEqual([record['state'] for record in results['dispositions']['entries']], [state])

    def test_kotlin_and_nested_classes_are_found_by_their_binary_name(self):
        with tempfile.TemporaryDirectory() as temp:
            module = Path(temp)
            classes = module / 'build/classes/kotlin/main/a'
            classes.mkdir(parents=True)
            (classes / 'Kt$Inner.class').write_bytes(
                class_file('a.Kt$Inner', 'Kt.kt', {('one', '()V'): (3, 4), ('two', '()V'): (8,)}))
            (module / 'pitest.log').write_text(failure('a.Kt$Inner'))
            found = mutation.uninstrumented_classes(module, module, {('a', 'Kt.kt'): {4, 5, 8}})
        self.assertEqual(found, {'a.Kt$Inner': {'reason': CAUSE, 'changed_lines': [4, 8]}})

    def test_the_scheduled_report_leaves_out_every_such_class(self):
        # No changed-line restriction there (CONV-206): each line of the class would be false debt.
        result = {'state': 'complete'}
        mutation.refuse_uninstrumented(result, {'a.Foo': {'reason': CAUSE, 'changed_lines': []}}, False)
        self.assertEqual(result['state'], 'not measured')


# @Verifies("CONV-207")
class UninstrumentedClassInPartsTest(unittest.TestCase):

    def test_the_judge_names_the_class_as_the_part_did(self):
        with checkout() as work:
            work.mutants = [('NO_COVERAGE', 10, 'Foo', 1), ('NO_COVERAGE', 12, 'Foo', 2),
                            ('KILLED', 21, 'Other', 3)]
            work.log_of = {'a.Foo': failure('a.Foo')}
            work.analyse(CHANGED)
            code, results, summary = work.judge(CHANGED)
        self.assertEqual(code, 1)
        self.assertEqual([module['state'] for module in results['modules']],
                         ['not measured', 'not measured', 'complete'])
        self.assertEqual(results['modules'][0]['error'].count('a.Foo'), 1)
        self.assertEqual([module.get('uninstrumented', {}).get('a.Foo', {}).get('changed_lines')
                          for module in results['modules']], [[10, 11], [12], None])
        self.assertEqual(sum(module['changed']['no_coverage'] for module in results['modules']), 0)
        self.assertIn('sirix-core (part 1 of 3): not measured', summary)

    def test_a_part_that_said_so_stays_unmeasured_when_its_log_is_lost(self):
        with checkout() as work:
            work.mutants = [('NO_COVERAGE', 10, 'Foo', 1), ('KILLED', 21, 'Other', 3)]
            work.log_of = {'a.Foo': failure('a.Foo')}
            work.analyse(CHANGED)
            (work.evidence / 'pr-mutation-part-1/sirix-core/pitest.log').unlink()
            code, results, _ = work.judge(CHANGED)
        self.assertEqual((code, results['modules'][0]['state']), (1, 'not measured'))
        self.assertIn(CAUSE, results['modules'][0]['error'])


if __name__ == '__main__':
    unittest.main()
