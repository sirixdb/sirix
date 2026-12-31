"""A class PIT cannot instrument is named as not measured (spec/CONV-conventions.md, CONV-205).

PIT's statuses describe test coverage only after the lane agent records instrumentation success.
"""
import json
import tempfile
import unittest
from pathlib import Path

from test_pr_mutation_dispositions import (census_record, class_file, entry,
                                           lane, mutant, mutation)
from test_pr_mutation_parts import CHANGED, checkout

CAUSE = 'org.pitest.reloc.asm.LimitExceededException: Too many operations'


def failure(name, cause=CAUSE):
    return f'{name}\t{cause}\n'


# @Verifies("CONV-205")
class UninstrumentedClassTest(unittest.TestCase):

    def test_its_lines_are_not_measured_instead_of_not_covered(self):
        with lane() as work:
            code, results, summary = work.run(
                [mutant('NO_COVERAGE', 11), mutant('SURVIVED', 5, klass='a.b.Baz', source='Baz.java')],
                baz_changed=(5,), targets=('a.Foo', 'a.b.Baz'), record=failure('a.Foo'))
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
                                                  census=[census_record(21)], record=failure('a.Foo'))
                self.assertEqual((code, results['modules'][0]['state']), (1, 'not measured'))
                self.assertNotIn('cannot read', summary)

    def test_an_empty_record_keeps_uncovered_lines_measured(self):
        with lane() as work:
            code, results, _ = work.run([mutant('NO_COVERAGE', 11)])
        module, = results['modules']
        self.assertEqual((code, module['state']), (1, 'complete'))
        self.assertEqual(module['changed']['no_coverage'], 1)

    def test_a_missing_record_withholds_even_killed_statuses_and_judgments(self):
        old = entry(method='other', descriptor='()V')
        with lane() as work:
            code, results, summary = work.run([mutant('KILLED', 11)], record=None,
                                               head=old, base=old)
        module, = results['modules']
        self.assertEqual((code, module['state']), (1, 'not measured'))
        self.assertIn('Instrumentation record unavailable', summary)
        self.assertEqual(module['total'], 0)
        self.assertEqual(module['changed']['total'], 0)
        self.assertIn('instrumentation_record', module['completion_rejections'])
        self.assertEqual([r['state'] for r in results['dispositions']['entries']], ['not judged'])

    def test_local_evidence_reader_excludes_recorded_failures(self):
        with lane() as work:
            work.run([mutant('NO_COVERAGE', 11)], record=failure('a.Foo'))
            report = work.output / 'sirix-core/report/mutations.xml'
            evidence, = mutation.load_evidence([report], [], {('a', 'Foo.java'): {11}})
        self.assertEqual(evidence.records, [])
        self.assertIn('uninstrumented', evidence.completion.rejections)

    def test_a_missing_record_preserves_timeout_and_error_states(self):
        for timed_out, exit_code, state in ((True, 0, 'timed out'), (False, 1, 'error')):
            with self.subTest(state=state), lane() as work:
                code, results, _ = work.run([mutant('KILLED', 11)], record=None,
                                             timed_out=timed_out, exit_code=exit_code)
            module, = results['modules']
            self.assertEqual((code, module['state'], module['total']), (1, state, 0))

    def test_a_malformed_record_cannot_establish_measurement(self):
        with lane() as work:
            code, results, _ = work.run([mutant('KILLED', 11)], record='a.Foo')
        module, = results['modules']
        self.assertEqual((code, module['state'], module['total']), (1, 'not measured', 0))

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
                                              record=failure('a.b.Baz'))
        module, = results['modules']
        self.assertEqual((code, module['state']), (0, 'complete'))
        self.assertEqual(module['uninstrumented'], {'a.b.Baz': {'reason': CAUSE, 'changed_lines': []}})

    def test_a_class_whose_compiled_form_is_missing_counts_as_changed(self):
        with lane() as work:
            code, results, _ = work.run([mutant('KILLED', 11)], record=failure('a.Gone'))
        module, = results['modules']
        self.assertEqual((code, module['state']), (1, 'not measured'))
        self.assertIn('a.Gone', module['error'])

    def test_every_class_and_reason_is_named_once(self):
        other = 'org.pitest.reloc.asm.LimitExceededException: Too many allocated bytes'
        with lane() as work:
            _, results, _ = work.run([], baz_changed=(5,), targets=('a.Foo', 'a.b.Baz'),
                                     record=failure('a.b.Baz', other) + failure('a.Foo') + failure('a.Foo'))
        error = results['modules'][0]['error']
        self.assertEqual(error.count(f'a.Foo ({CAUSE}); a.b.Baz ({other}), '), 1)

    def test_a_killed_run_keeps_its_deadline_and_names_the_class(self):
        with lane() as work:
            code, results, _ = work.run(
                [], report=False, timed_out=True, record=failure('a.Foo'), baz_changed=(5,),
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
        for record, state in (('', 'stale'), (failure('a.Foo'), 'not judged')):
            with self.subTest(state=state), lane() as work:
                _, results, _ = work.run([mutant('NO_COVERAGE', 11)], head=old, base=old, record=record)
                self.assertEqual([record['state'] for record in results['dispositions']['entries']], [state])

    def test_kotlin_and_nested_classes_are_found_by_their_binary_name(self):
        with tempfile.TemporaryDirectory() as temp:
            module = Path(temp)
            classes = module / 'build/classes/kotlin/main/a'
            classes.mkdir(parents=True)
            (classes / 'Kt$Inner.class').write_bytes(
                class_file('a.Kt$Inner', 'Kt.kt', {('one', '()V'): (3, 4), ('two', '()V'): (8,)}))
            (module / 'report').mkdir()
            (module / 'report' / mutation.UNINSTRUMENTED_FILE).write_text(failure('a.Kt$Inner'))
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
            work.record_of = {'a.Foo': failure('a.Foo')}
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

    def test_a_part_preserves_failures_when_its_record_and_log_are_lost(self):
        with checkout() as work:
            work.mutants = [('NO_COVERAGE', 10, 'Foo', 1), ('KILLED', 21, 'Other', 3)]
            work.record_of = {'a.Foo': failure('a.Foo')}
            old = entry(method='other', descriptor='()V')
            work.analyse(CHANGED, head=old, base=old)
            (work.evidence / 'pr-mutation-part-1/sirix-core/pitest.log').unlink(missing_ok=True)
            (work.evidence / 'pr-mutation-part-1/sirix-core/report' / mutation.UNINSTRUMENTED_FILE).unlink()
            code, results, _ = work.judge(CHANGED, head=old, base=old)
        self.assertEqual((code, results['modules'][0]['state']), (1, 'not measured'))
        module = results['modules'][0]
        self.assertIn(CAUSE, module['error'])
        self.assertEqual(module['uninstrumented'], {'a.Foo': {'reason': CAUSE, 'changed_lines': [10, 11]}})
        self.assertIn('uninstrumented', module['completion_rejections'])
        self.assertEqual((module['total'], module['changed']['total']), (0, 0))
        self.assertEqual(module['changed']['failing'], [])
        self.assertEqual([r['state'] for r in results['dispositions']['entries']], ['not judged'])

    def test_recorded_failures_still_filter_a_reread_with_an_empty_record(self):
        with checkout() as work:
            work.mutants = [('NO_COVERAGE', 10, 'Foo', 1), ('KILLED', 21, 'Other', 3)]
            work.record_of = {'a.Foo': failure('a.Foo')}
            work.analyse(CHANGED)
            (work.evidence / 'pr-mutation-part-1/sirix-core/report' / mutation.UNINSTRUMENTED_FILE).write_text('')
            code, results, _ = work.judge(CHANGED)
        module = results['modules'][0]
        self.assertEqual((code, module['state'], module['total']), (1, 'not measured', 0))
        self.assertIn('uninstrumented', module['completion_rejections'])

    def test_a_part_with_no_record_is_not_measured_by_the_judge(self):
        with checkout() as work:
            work.mutants = [('KILLED', 10, 'Foo', 1), ('KILLED', 21, 'Other', 3)]
            work.analyse(CHANGED)
            (work.evidence / 'pr-mutation-part-1/sirix-core/report' / mutation.UNINSTRUMENTED_FILE).unlink()
            code, results, _ = work.judge(CHANGED)
        module = results['modules'][0]
        self.assertEqual((code, module['state']), (1, 'not measured'))
        self.assertEqual(module['total'], 0)
        self.assertIn('instrumentation_record', module['completion_rejections'])

    def test_a_part_whose_recorded_failures_are_damaged_is_unusable(self):
        # The part said what it could not measure; a judge that cannot read that must not guess.
        good = {'reason': CAUSE, 'changed_lines': [10]}
        damaged = [('uninstrumented', value) for value in (
            ['a.Foo'], {'a Foo': good}, {'a.Foo': CAUSE}, {'a.Foo': {**good, 'reason': ''}},
            {'a.Foo': {'reason': CAUSE}}, {'a.Foo': {**good, 'changed_lines': [0]}},
            {'a.Foo': {**good, 'changed_lines': '10'}})]
        damaged += [('completion_rejections', value) for value in (['uninstrumented'], {'uninstrumented': 1})]
        for field, value in damaged:
            with self.subTest(field=field, value=value), checkout() as work:
                work.mutants = [('KILLED', 10, 'Foo', 1), ('KILLED', 21, 'Other', 3)]
                work.analyse(CHANGED)
                path = work.evidence / 'pr-mutation-part-1/results.json'
                results = json.loads(path.read_text())
                results['modules'][0][field] = value
                path.write_text(json.dumps(results))
                code, results, _ = work.judge(CHANGED)
                self.assertEqual((code, results['modules'][0]['state']), (1, 'error'))
                self.assertIn('the evidence of the part is unusable', results['modules'][0]['error'])
                self.assertIn('invalid recorded', results['modules'][0]['error'])


# @Verifies("CONV-203")
class UninstrumentedClassOfflineTest(unittest.TestCase):

    def test_a_run_without_a_record_gives_the_local_check_no_status(self):
        with lane() as work:
            work.run([mutant('KILLED', 11)], record=None)
            report = work.output / 'sirix-core/report/mutations.xml'
            evidence, = mutation.load_evidence([report], [], {('a', 'Foo.java'): {11}})
        self.assertEqual(evidence.records, [])
        self.assertIn('instrumentation_record', evidence.completion.rejections)


if __name__ == '__main__':
    unittest.main()
