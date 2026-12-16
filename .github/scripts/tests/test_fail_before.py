"""Behavioural contracts of the fail-before proof, one class per clause of CONV-308.

The requirement text is CONV-308 in spec/CONV-conventions.md. The arms run against a fixture
repository whose `gradlew` is a stand-in: it "runs" a test by reading the test's expectation from
`<module>/src/test/<filter>.txt` and the implementation from `<module>/src/main/impl.txt`, and
writes a JUnit report the way Gradle does. Nothing here starts Gradle or a JVM.
"""
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

from evidence_fixture import Repository, evidence, load, run_main

fail_before = load('fail_before')

STAND_IN = r'''#!/usr/bin/env python3
"""A stand-in Gradle wrapper: one test task, one --tests filter, a JUnit report."""
import json, os, pathlib, sys
arguments = sys.argv[1:]
task = next(argument for argument in arguments if argument.startswith(':'))
test_filter = arguments[arguments.index('--tests') + 1]
print('> Task ' + task, flush=True)
project, name = task[1:].split(':')
directory = pathlib.Path({'core': 'modules/core'}.get(project, project))
test_root = directory / 'src' / 'test'
with open(os.environ['STAND_IN_LOG'], 'a') as log:
    log.write(json.dumps({
        'argv': arguments, 'limited': os.environ.get('LIMITED') == '1',
        'timed': [v for v in ('SIRIX_BENCH_LEDGER', 'SIRIX_BENCH_TIER') if v in os.environ],
        'tests': sorted(str(p.relative_to(test_root)) for p in test_root.rglob('*') if p.is_file()),
        'impl': (directory / 'src/main/impl.txt').read_text().strip()}) + '\n')
test = test_root / (test_filter + '.txt')
if not test.exists():
    print('No tests found for given includes: ' + test_filter)
    sys.exit(1)
lines = dict(line.split(': ', 1) for line in test.read_text().splitlines() if ': ' in line)
if 'rewrite' in lines:  # a build that rewrites its own tracked test source, as golden-file tests do
    test.write_text(test.read_text() + lines['rewrite'] + '\n')
implementation = (directory / 'src/main/impl.txt').read_text()
if 'needs' in lines and lines['needs'] not in implementation:
    print('compilation failed')
    sys.exit(1)
results = directory / 'build' / 'test-results' / name
results.mkdir(parents=True, exist_ok=True)
if 'report' in lines and lines['report'] not in implementation:
    (results / 'TEST-broken.xml').write_text('<testsuite tests="1"')
    sys.exit(1)
skipped = 1 if lines.get('skip') == 'yes' else 0
failed = 0 if skipped or lines['expect'] in implementation else 1
(results / ('TEST-%s.xml' % test_filter)).write_text(
    '<testsuite name="%s" tests="1" failures="%d" errors="0" skipped="%d"/>'
    % (test_filter, failed, skipped))
sys.exit(1 if failed else 0)
'''

LIMITER = r'''#!/usr/bin/env python3
import os, sys
os.environ['LIMITED'] = '1'
os.execvp(sys.argv[1], sys.argv[1:])
'''


class ProofRepository(unittest.TestCase):
    """A fixture project: module `core` at modules/core, and a bug the head fixes."""

    def setUp(self):
        self.repository = Repository()
        self.addCleanup(self.repository.close)
        self.log = self.repository.root.parent / (self.repository.root.name + '.log')
        self.addCleanup(lambda: self.log.unlink() if self.log.exists() else None)
        environment = patch.dict(os.environ, {'STAND_IN_LOG': str(self.log)})
        environment.start()
        self.addCleanup(environment.stop)
        os.environ.pop(fail_before.LIMITER_VARIABLE, None)
        self.repository.write('gradlew', STAND_IN, executable=True)
        self.repository.write('.gitignore', 'build/\n')
        self.repository.write('settings.gradle', "include(':core')\ninclude(':plain')\n"
                              "project(':core').projectDir = file('modules/core')\n"
                              "project(':ghost').projectDir = file('modules/ghost')\n")
        self.repository.write('modules/core/src/main/impl.txt', 'buggy common\n')
        self.repository.write('modules/core/src/test/a.OldTest.txt', 'expect: common\n')
        self.repository.write('modules/core/src/test/a.GoneTest.txt', 'expect: common\n')
        self.base = self.repository.commit('base')
        self.repository.git('checkout', '-q', '-b', 'fix')

    def fix(self, tests, implementation='fixed common api\n', removed=()):
        self.repository.write('modules/core/src/main/impl.txt', implementation)
        for name, text in tests.items():
            self.repository.write('modules/core/src/test/%s.txt' % name, text)
        for name in removed:
            self.repository.remove('modules/core/src/test/%s.txt' % name)
        return self.repository.commit('fix')

    def manifest(self):
        return str(self.repository.root / '.github/evidence/fix.json')

    def prove(self, *tests, extra=()):
        arguments = ['--base', 'main', '--manifest', self.manifest()]
        for task, test_filter in tests:
            arguments += ['--test', task, test_filter]
        return run_main(fail_before, self.repository.root, *(arguments + list(extra)))

    def entries(self):
        return {entry['filter']: entry
                for entry in json.loads(Path(self.manifest()).read_text())['entries']}

    def runs(self):
        if not self.log.exists():
            return []
        return [json.loads(line) for line in self.log.read_text().splitlines()]


class ProofTest(ProofRepository):
    """CONV-308 'The two arms' and 'Output': the proven case and its manifest entry."""

    def test_a_test_that_fails_before_and_passes_after_is_proven(self):
        head = self.fix({'a.BugTest': 'expect: fixed\n'})
        status, output = self.prove((':core:test', 'a.BugTest'))
        self.assertEqual(0, status, output)
        self.assertEqual({
            'id': 'fail-before-core-test-a.bugtest', 'kind': 'fail-before', 'commit': head,
            'base': self.base, 'task': ':core:test', 'filter': 'a.BugTest',
            'verdict': 'proven', 'head_exit': 0, 'base_exit': 1, 'head_tests': 1,
            'head_failed': 0, 'head_skipped': 0, 'base_tests': 1, 'base_failed': 1},
            self.entries()['a.BugTest'])
        self.assertIn(':core:test a.BugTest: proven (head exit 0, base exit 1)', output)

    def test_the_base_arm_runs_the_base_code_with_the_heads_test_sources(self):
        self.fix({'a.BugTest': 'expect: fixed\n', 'a.OldTest': 'expect: buggy\n'},
                 removed=('a.GoneTest',))
        status, output = self.prove((':core:test', 'a.BugTest'))
        self.assertEqual(0, status, output)
        head_run, base_run = self.runs()
        self.assertEqual('fixed common api', head_run['impl'])
        self.assertEqual('buggy common', base_run['impl'])
        self.assertEqual(['a.BugTest.txt', 'a.OldTest.txt'], base_run['tests'])
        self.assertEqual(['a.BugTest.txt', 'a.OldTest.txt'], head_run['tests'])

    def test_the_entry_written_is_one_the_check_accepts(self):
        self.fix({'a.BugTest': 'expect: fixed\n'})
        self.prove((':core:test', 'a.BugTest'))
        self.repository.commit('manifest')
        status, output = run_main(evidence, self.repository.root, 'check', '--base-sha',
                                  self.base)
        self.assertEqual(0, status, output)

    def test_several_tests_each_get_an_entry_and_the_status_needs_all_proven(self):
        self.fix({'a.BugTest': 'expect: fixed\n', 'a.SameTest': 'expect: common\n'})
        status, output = self.prove((':core:test', 'a.BugTest'), (':core:test', 'a.SameTest'))
        self.assertEqual(1, status, output)
        entries = self.entries()
        self.assertEqual('proven', entries['a.BugTest']['verdict'])
        self.assertEqual('passes-before', entries['a.SameTest']['verdict'])
        self.assertEqual(['head', 'head', 'base', 'base'],
                         ['head' if run['impl'].startswith('fixed') else 'base'
                          for run in self.runs()])

    def test_the_base_arm_runs_only_the_tests_that_pass_at_the_head(self):
        self.fix({'a.BugTest': 'expect: fixed\n', 'a.NeverTest': 'expect: never\n'})
        status, output = self.prove((':core:test', 'a.BugTest'), (':core:test', 'a.NeverTest'))
        self.assertEqual(1, status, output)
        self.assertEqual([('head', 'a.BugTest'), ('head', 'a.NeverTest'), ('base', 'a.BugTest')],
                         [('head' if run['impl'].startswith('fixed') else 'base', run['argv'][-1])
                          for run in self.runs()])
        self.assertEqual('fails-at-head', self.entries()['a.NeverTest']['verdict'])

    def test_a_test_source_whose_path_begins_with_a_dash_is_applied(self):
        self.repository.write('-legacy/src/test/x.txt', 'old\n')
        self.repository.write('-legacy/src/test/gone.txt', 'old\n')
        self.base = self.repository.commit('dash path')
        self.repository.git('branch', '-f', 'main', self.base)
        self.repository.write('-legacy/src/test/x.txt', 'new\n')
        self.repository.remove('-legacy/src/test/gone.txt')
        self.fix({'a.BugTest': 'expect: fixed\n'})
        status, output = self.prove((':core:test', 'a.BugTest'))
        self.assertEqual(0, status, output)

    def test_an_existing_manifest_keeps_its_other_entries_and_a_rerun_replaces(self):
        self.fix({'a.BugTest': 'expect: fixed\n'})
        evidence.write_entries(Path(self.manifest()), [{
            'id': 'unit', 'kind': 'command', 'commit': self.base, 'argv': ['true'],
            'exit': 0, 'rerun': False}])
        self.prove((':core:test', 'a.BugTest'))
        self.prove((':core:test', 'a.BugTest'))
        ids = [entry['id'] for entry in
               json.loads(Path(self.manifest()).read_text())['entries']]
        self.assertEqual(['unit', 'fail-before-core-test-a.bugtest'], ids)

    def test_an_entry_id_never_ends_in_a_separator(self):
        test = fail_before.Test('core', 'test', 'a.*', 'modules/core')
        self.assertEqual('fail-before-core-test-a.', fail_before.entry_id(test))

    def test_the_same_filter_on_two_tasks_gets_two_entries(self):
        self.fix({'a.BugTest': 'expect: fixed\n'})
        self.prove((':core:test', 'a.BugTest'), (':core:fastTest', 'a.BugTest'))
        ids = [entry['id'] for entry in
               json.loads(Path(self.manifest()).read_text())['entries']]
        self.assertEqual(['fail-before-core-test-a.bugtest',
                          'fail-before-core-fasttest-a.bugtest'], ids)


class OutcomeTest(ProofRepository):
    """CONV-308: no-result, fails-at-head and passes-before, and why an exit status is no
    failure."""

    def verdict(self, test_text, test_filter='a.BugTest', implementation='fixed common api\n'):
        self.fix({'a.BugTest': test_text}, implementation)
        status, output = self.prove((':core:test', test_filter))
        self.assertEqual(1, status, output)
        return self.entries()[test_filter]

    def test_a_test_that_already_passes_before_is_not_proven(self):
        entry = self.verdict('expect: common\n')
        self.assertEqual(('passes-before', 0, 0), (entry['verdict'], entry['base_exit'],
                                                   entry['base_failed']))

    def test_a_test_that_does_not_pass_at_the_head_skips_the_base_arm(self):
        entry = self.verdict('expect: never\n')
        self.assertEqual(('fails-at-head', None, None),
                         (entry['verdict'], entry['base_exit'], entry['base_tests']))
        self.assertEqual(1, len(self.runs()))
        self.assertEqual('fix', self.repository.git('rev-parse', '--abbrev-ref', 'HEAD'))

    def test_a_filter_that_matches_nothing_is_no_result_not_a_failure(self):
        entry = self.verdict('expect: fixed\n', test_filter='a.MissingTest')
        self.assertEqual(('no-result', 1, None), (entry['verdict'], entry['head_exit'],
                                                  entry['head_tests']))

    def test_a_base_that_does_not_compile_is_no_result(self):
        entry = self.verdict('needs: api\nexpect: fixed\n')
        self.assertEqual(('no-result', 0, 1, None),
                         (entry['verdict'], entry['head_exit'], entry['base_exit'],
                          entry['base_tests']))

    def test_a_test_skipped_at_the_head_does_not_pass(self):
        entry = self.verdict('skip: yes\nexpect: fixed\n')
        self.assertEqual(('fails-at-head', 1, 1), (entry['verdict'], entry['head_tests'],
                                                   entry['head_skipped']))

    def test_stale_results_from_an_earlier_run_are_never_read(self):
        self.fix({'a.BugTest': 'expect: fixed\n'})
        results = self.repository.root / 'modules/core/build/test-results/test'
        results.mkdir(parents=True)
        (results / 'TEST-old.xml').write_text('<testsuite tests="5" failures="0"/>')
        status, output = self.prove((':core:test', 'a.MissingTest'))
        self.assertEqual(1, status, output)
        self.assertEqual('no-result', self.entries()['a.MissingTest']['verdict'])

    def test_classify_orders_the_verdicts(self):
        Outcome = fail_before.Outcome
        passing, failing = Outcome(0, 1, 0, 0), Outcome(1, 1, 1, 0)
        empty = Outcome(1)
        self.assertEqual('no-result', fail_before.classify(empty, failing))
        self.assertEqual('no-result', fail_before.classify(Outcome(0, 0, 0, 0), failing))
        self.assertEqual('fails-at-head', fail_before.classify(failing, failing))
        self.assertEqual('fails-at-head', fail_before.classify(Outcome(1, 1, 0, 0), failing))
        self.assertEqual('no-result', fail_before.classify(passing, None))
        self.assertEqual('no-result', fail_before.classify(passing, empty))
        self.assertEqual('passes-before', fail_before.classify(passing, passing))
        self.assertEqual('passes-before', fail_before.classify(passing, Outcome(1, 1, 0, 1)))
        self.assertEqual('proven', fail_before.classify(passing, Outcome(0, 2, 1, 0)))

    def test_results_sum_every_report_and_count_errors_as_failures(self):
        directory = self.repository.root / 'reports'
        directory.mkdir()
        (directory / 'TEST-a.xml').write_text(
            '<testsuite tests="3" failures="1" errors="1" skipped="1"/>')
        (directory / 'TEST-b.xml').write_text('<testsuite tests="2"/>')
        (directory / 'other.xml').write_text('<testsuite tests="9" failures="9"/>')
        (directory / 'TEST-c.xml').write_text('<testsuite name="empty"/>')
        self.assertEqual((5, 2, 1), fail_before.read_results(directory))
        self.assertIsNone(fail_before.read_results(self.repository.root / 'absent'))


class CheckoutRestoreTest(ProofRepository):
    """CONV-308 'The working tree': start clean, end where it started, whatever happened."""

    def test_the_branch_and_a_clean_tree_are_restored(self):
        head = self.fix({'a.BugTest': 'expect: fixed\n'})
        self.prove((':core:test', 'a.BugTest'))
        self.assertEqual('fix', self.repository.git('rev-parse', '--abbrev-ref', 'HEAD'))
        self.assertEqual(head, self.repository.head())
        self.assertEqual('?? .github/', self.repository.git('status', '--porcelain'))

    def test_a_detached_start_is_restored_detached_at_the_head(self):
        head = self.fix({'a.BugTest': 'expect: fixed\n'})
        self.repository.git('checkout', '-q', '--detach', head)
        self.repository.git('branch', head, self.base)  # a branch named like the head commit
        status, output = self.prove((':core:test', 'a.BugTest'))
        self.assertEqual(0, status, output)
        self.assertEqual('HEAD', self.repository.git('rev-parse', '--abbrev-ref', 'HEAD'))
        self.assertEqual(head, self.repository.head())

    def test_a_failure_in_the_base_arm_still_restores_the_head(self):
        head = self.fix({'a.BugTest': 'report: fixed\nexpect: fixed\n'})
        status, output = self.prove((':core:test', 'a.BugTest'))
        self.assertEqual(2, status, output)
        self.assertIn('not a readable JUnit report', output)
        self.assertEqual('fix', self.repository.git('rev-parse', '--abbrev-ref', 'HEAD'))
        self.assertEqual(head, self.repository.head())
        self.assertEqual('', self.repository.git('status', '--porcelain'))

    def test_a_build_that_rewrites_a_tracked_test_source_still_gets_the_head_back(self):
        head = self.fix({'a.BugTest': 'expect: fixed\nrewrite: regenerated\n'})
        status, output = self.prove((':core:test', 'a.BugTest'))
        self.assertEqual(0, status, output)
        self.assertEqual('fix', self.repository.git('rev-parse', '--abbrev-ref', 'HEAD'))
        self.assertEqual(head, self.repository.head())
        self.assertEqual('?? .github/', self.repository.git('status', '--porcelain'))

    def test_the_base_arm_runs_at_the_merge_base_even_beside_a_branch_named_like_it(self):
        head = self.fix({'a.BugTest': 'expect: fixed\n'})
        self.repository.git('branch', self.base, head)
        status, output = self.prove((':core:test', 'a.BugTest'))
        self.assertEqual(0, status, output)
        entry = self.entries()['a.BugTest']
        self.assertEqual(('proven', self.base, 1), (entry['verdict'], entry['base'],
                                                     entry['base_failed']))

    def test_the_restore_command_is_printed_before_the_tree_moves(self):
        self.fix({'a.BugTest': 'expect: fixed\n'})
        _, output = self.prove((':core:test', 'a.BugTest'))
        self.assertIn('restore it with: git checkout -f fix\n', output)
        self.assertLess(output.index('restore it with'), output.rindex('running'))

    def test_an_uncommitted_manifest_survives_the_base_arm(self):
        self.fix({'a.BugTest': 'expect: fixed\n'})
        Path(self.manifest()).parent.mkdir(parents=True)
        evidence.write_entries(Path(self.manifest()), [{
            'id': 'unit', 'kind': 'command', 'commit': self.base, 'argv': ['true'],
            'exit': 0, 'rerun': False}])
        self.repository.commit('manifest')
        evidence.write_entries(Path(self.manifest()), [{
            'id': 'draft', 'kind': 'command', 'commit': self.base, 'argv': ['true'],
            'exit': 0, 'rerun': False}])
        status, output = self.prove((':core:test', 'a.BugTest'))
        self.assertEqual(0, status, output)
        ids = [entry['id'] for entry in
               json.loads(Path(self.manifest()).read_text())['entries']]
        self.assertEqual(['unit', 'draft', 'fail-before-core-test-a.bugtest'], ids)


class TestSelectionTest(ProofRepository):
    """CONV-308 'Input': a project the build has, a test task, and no timed work."""

    def refused(self, task, test_filter='a.BugTest'):
        self.fix({'a.BugTest': 'expect: fixed\n'})
        status, output = self.prove((task, test_filter))
        self.assertEqual(2, status, output)
        self.assertEqual([], self.runs())
        return output

    def test_timed_tasks_are_refused_in_any_case(self):
        for task in (':core:benchTest', ':core:jmhTest', ':core:perfTest', ':core:timedTest',
                     ':core:microBenchmarkTest', ':benchmarks:test'):
            with self.subTest(task=task):
                self.assertIn('names timed work', self.refused(task))

    def test_a_task_that_is_not_a_test_task_is_refused(self):
        for task in (':core:jmh', ':core:build', ':core:tests', ':core:testing'):
            with self.subTest(task=task):
                self.assertIn(task, self.refused(task))

    def test_a_project_the_build_does_not_include_is_refused(self):
        self.assertIn('includes no project other', self.refused(':other:test'))

    def test_a_malformed_task_path_or_filter_is_refused(self):
        for task, test_filter in ((':core', 'a.B'), ('core:test', 'a.B'), (':core:test:x', 'a.B'),
                                  (':Core:test', 'a.B')):
            with self.subTest(task=task):
                self.assertIn('%s is not a Gradle task path' % task,
                              self.refused(task, test_filter))
        for test_filter in ('a b', '1a.B', 'a#b', ''):
            with self.subTest(test_filter=test_filter):
                self.assertIn('%r is not a test filter' % test_filter,
                              self.refused(':core:test', test_filter))

    def test_projects_come_from_settings_gradle(self):
        self.assertEqual({'core': 'modules/core', 'plain': 'plain'},
                         fail_before.project_directories(self.repository.root))
        test = fail_before.parse_test(':plain:integrationTest', 'a.*Test',
                                      {'plain': 'plain'})
        self.assertEqual((':plain:integrationTest', 'a.*Test'), (test.task_path, test.filter))

    def test_the_shipped_settings_resolve_the_core_module(self):
        root = Path(__file__).resolve().parents[3]
        self.assertEqual('bundles/sirix-core',
                         fail_before.project_directories(root)['sirix-core'])


class TestSourcesTest(ProofRepository):
    """CONV-308 'The two arms', rule 2: what a test source is, and refusing a change with none."""

    def test_a_test_source_is_a_path_with_src_test(self):
        for path, expected in (('m/src/test/java/A.java', True), ('src/test/x.txt', True),
                               ('m/src/test', True),
                               ('m/src/main/java/A.java', False), ('m/src/testing/A', False),
                               ('m/test/src/A', False), ('src/tests/A', False)):
            with self.subTest(path=path):
                self.assertEqual(expected, fail_before.is_test_source(path))

    def test_a_change_without_test_sources_is_refused(self):
        self.fix({})
        status, output = self.prove((':core:test', 'a.OldTest'))
        self.assertEqual(2, status, output)
        self.assertIn('touches no test source', output)

    def test_a_change_that_only_deletes_a_test_is_accepted(self):
        self.fix({}, removed=('a.GoneTest',))
        status, output = self.prove((':core:test', 'a.OldTest'))
        self.assertEqual(1, status, output)
        self.assertEqual('passes-before', self.entries()['a.OldTest']['verdict'])

    def test_a_merge_base_equal_to_the_head_is_refused(self):
        status, output = self.prove((':core:test', 'a.OldTest'))
        self.assertEqual(2, status, output)
        self.assertIn('no change to prove', output)

    def test_a_dirty_tree_is_refused_before_any_run(self):
        self.fix({'a.BugTest': 'expect: fixed\n'})
        self.repository.write('modules/core/src/main/impl.txt', 'edited\n')
        status, output = self.prove((':core:test', 'a.BugTest'))
        self.assertEqual(2, status, output)
        self.assertIn('the fail-before proof needs a working tree equal to the head', output)
        self.assertEqual([], self.runs())


class LimiterTest(ProofRepository):
    """CONV-308 'Limits': the limiter prefix, the run options and no timed environment."""

    def test_every_invocation_goes_through_the_limiter_with_the_run_options(self):
        limiter = self.repository.root.parent / (self.repository.root.name + '-limiter.py')
        limiter.write_text(LIMITER)
        self.addCleanup(limiter.unlink)
        self.fix({'a.BugTest': 'expect: fixed\n'})
        with patch.dict(os.environ, {
                fail_before.LIMITER_VARIABLE: '%s %s' % (sys.executable, limiter),
                'SIRIX_BENCH_LEDGER': 'ledger.jsonl', 'SIRIX_BENCH_TIER': 'gate'}):
            status, output = self.prove((':core:test', 'a.BugTest'), extra=['--heap', '1536m'])
        self.assertEqual(0, status, output)
        runs = self.runs()
        self.assertEqual(2, len(runs))
        for run in runs:
            self.assertTrue(run['limited'])
            self.assertEqual([], run['timed'])
            self.assertEqual(['--no-daemon', '--console=plain', '-Dorg.gradle.jvmargs=-Xmx2g',
                              '-PtestHeapMin=512m', '-PtestHeapMax=1536m', ':core:test',
                              '--rerun', '--tests', 'a.BugTest'], run['argv'])

    def test_without_the_variable_gradle_runs_directly_with_the_default_heap(self):
        test = fail_before.Test('core', 'test', 'a.B', 'modules/core')
        with patch.dict(os.environ, {fail_before.LIMITER_VARIABLE: '  '}):
            command = fail_before.gradle_command(test, '2g')
        self.assertEqual('./gradlew', command[0])
        self.assertIn('-PtestHeapMax=2g', command)

    def test_the_heap_given_is_the_heap_gradle_gets(self):
        self.fix({'a.BugTest': 'expect: fixed\n'})
        for heap in ('3g', '1536m'):
            with self.subTest(heap=heap):
                status, output = self.prove((':core:test', 'a.BugTest'), extra=['--heap', heap])
                self.assertEqual(0, status, output)
                self.assertIn('-PtestHeapMax=' + heap, self.runs()[-1]['argv'])

    def test_a_malformed_heap_is_refused(self):
        self.fix({'a.BugTest': 'expect: fixed\n'})
        for heap in ('2G', '0g', '2', 'lots', '\u0663g', '2g ', '2g,-Xmx9g'):
            with self.subTest(heap=heap):
                status, output = self.prove((':core:test', 'a.BugTest'), extra=['--heap', heap])
                self.assertEqual(2, status, output)
                self.assertIn('--heap must be a size such as 2g or 1536m', output)
        self.assertEqual([], self.runs())


class FailClosedTest(ProofRepository):
    """CONV-308 'Output', last sentence: refused input exits 2 and writes nothing."""

    def test_a_manifest_outside_the_evidence_directory_is_refused(self):
        self.fix({'a.BugTest': 'expect: fixed\n'})
        status, output = run_main(fail_before, self.repository.root, '--base', 'main',
                                  '--manifest', str(self.repository.root / 'x.json'),
                                  '--test', ':core:test', 'a.BugTest')
        self.assertEqual(2, status, output)
        self.assertEqual([], self.runs())

    def test_an_unknown_base_is_refused(self):
        self.fix({'a.BugTest': 'expect: fixed\n'})
        status, output = run_main(fail_before, self.repository.root, '--base', 'nowhere',
                                  '--manifest', self.manifest(),
                                  '--test', ':core:test', 'a.BugTest')
        self.assertEqual(2, status, output)
        self.assertFalse(Path(self.manifest()).exists())

    def test_a_base_that_looks_like_an_option_is_refused(self):
        self.fix({'a.BugTest': 'expect: fixed\n'})
        for base in ('--all', ' ', '-x', 'main~1', 'a..b'):
            with self.subTest(base=base):
                status, output = run_main(fail_before, self.repository.root, '--base=' + base,
                                          '--manifest', self.manifest(),
                                          '--test', ':core:test', 'a.BugTest')
                self.assertEqual(2, status, output)
                self.assertIn('--base must be a hexadecimal commit ID or a ref name', output)
        self.assertEqual([], self.runs())
        self.assertEqual([], self.runs())

    def test_a_test_source_named_like_a_glob_is_applied_literally(self):
        self.repository.write('modules/core/src/test/a.Old*Test.txt', 'expect: common\n')
        self.repository.write('modules/core/src/test/a.OldKeepTest.txt', 'expect: common\n')
        self.base = self.repository.commit('glob-like names')
        self.repository.git('branch', '-f', 'main', self.base)
        self.fix({'a.BugTest': 'expect: fixed\n'}, removed=('a.Old*Test',))
        status, output = self.prove((':core:test', 'a.BugTest'))
        self.assertEqual(0, status, output)
        base_run = self.runs()[-1]
        self.assertEqual('buggy common', base_run['impl'])
        self.assertIn('a.OldKeepTest.txt', base_run['tests'])
        self.assertNotIn('a.Old*Test.txt', base_run['tests'])

    def test_a_wrapper_that_cannot_start_is_refused(self):
        self.fix({'a.BugTest': 'expect: fixed\n'})
        with patch.dict(os.environ, {fail_before.LIMITER_VARIABLE: 'no-such-limiter-here'}):
            status, output = self.prove((':core:test', 'a.BugTest'))
        self.assertEqual(2, status, output)
        self.assertIn('cannot start no-such-limiter-here', output)

    def test_every_required_option_is_required(self):
        test = ['--test', ':core:test', 'a.BugTest']
        for arguments in (['--base', 'main', '--manifest', self.manifest()],
                          ['--base', 'main'] + test, ['--manifest', self.manifest()] + test):
            with self.subTest(arguments=arguments):
                status, output = run_main(fail_before, self.repository.root, *arguments)
                self.assertEqual(2, status, output)
        self.assertEqual([], self.runs())


class CommandLineTest(ProofRepository):
    """CONV-308 as a program: it finds its repository, and each run line precedes the run."""

    def install(self):
        scripts = self.repository.root / '.github' / 'scripts'
        scripts.mkdir(parents=True)
        for module in (fail_before, evidence):
            (scripts / Path(module.__file__).name).write_text(Path(module.__file__).read_text())
        self.repository.write('.gitignore', 'build/\n__pycache__/\n')
        self.repository.commit('install')
        self.repository.git('branch', '-f', 'main', self.repository.head())
        self.fix({'a.BugTest': 'expect: fixed\n'})
        return scripts / 'fail_before.py'

    def run_installed(self, script):
        return subprocess.run(
            [sys.executable, '-B', str(script), '--base', 'main',
             '--manifest', '.github/evidence/fix.json', '--test', ':core:test', 'a.BugTest'],
            capture_output=True, text=True, cwd=str(self.repository.root))

    def test_the_installed_script_proves_in_its_own_repository(self):
        completed = self.run_installed(self.install())
        self.assertEqual(0, completed.returncode, completed.stdout + completed.stderr)
        lines = completed.stdout.splitlines()
        self.assertTrue(lines[0].startswith('running '), lines)
        self.assertEqual('> Task :core:test', lines[1])
        self.assertTrue(any(line.startswith('moving the working tree') for line in lines), lines)
        self.assertEqual('proven', self.entries()['a.BugTest']['verdict'])

    def test_the_restore_command_survives_a_kill_while_the_tree_moves(self):
        script = self.install()
        # Killed by the first checkout of the base arm, as an operator's interrupt would.
        hook = self.repository.root / '.git' / 'hooks' / 'post-checkout'
        hook.write_text('#!/bin/sh\nkill -9 "$(ps -o ppid= -p "$PPID" | tr -d " ")"\n')
        hook.chmod(0o755)
        completed = self.run_installed(script)
        self.assertEqual(-9, completed.returncode, completed.stdout + completed.stderr)
        self.assertIn('if this process is killed, restore it with: git checkout -f fix',
                      completed.stdout)


if __name__ == '__main__':
    unittest.main()
