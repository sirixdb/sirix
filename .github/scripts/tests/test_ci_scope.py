"""Which jobs a pull request runs and what became of them (spec/CONV-conventions.md, CONV-501-504).

The rule is checked on a small repository against the requirement's four clauses, and by properties
against a plain model of it. `RepositoryTest` compares the rule's table with the real workflow, so a
new job, a renamed check or a new module test that the table does not know fails here.
"""
import contextlib
from dataclasses import dataclass
import io
import itertools
import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml
from workflow_semantics import commands, expression
from hypothesis import given, settings, strategies as st

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
import ci_scope  # noqa: E402  (the script directory is not a package)

settings.register_profile('scope', max_examples=150, deadline=None, derandomize=True)
settings.load_profile('scope')

ROOT = SCRIPTS.parents[1]
WORKFLOWS = ROOT / '.github/workflows'
ALWAYS = {'Build', 'PythonTooling', 'ChangelogFragments', 'FrozenCorpus', 'PrivateText', 'EvidenceManifest',
          'SpecTrace', 'BenchTooling'}
MUTATION = {'MutationTesting', 'MutationTestingRest'}
CORE_TESTS = {'TestCore', 'TestPlatformsCore'}
QUERY_TESTS = {'TestQuery', 'TestPlatformsQuery', 'NativeImageTest', 'TestRestApi'}
EVERY = ALWAYS | MUTATION | CORE_TESTS | QUERY_TESTS | {'Sonar', 'FirstProgram'}


def judge_uniform_fixture(plan, results, advisory=()):
    individual = {check: results.get(name, 'missing')
                  for name, job in ci_scope.JOBS.items() for check in job.checks}
    return ci_scope.judge(plan, results, advisory, individual)


def module(directory, *dependencies, literals=()):
    return ci_scope.Module(directory, frozenset(dependencies), frozenset(literals))


MODULES = {
    'sirix-core': module('bundles/sirix-core', literals={'spec/JAPI.md'}),
    'sirix-query': module('bundles/sirix-query', 'sirix-core', literals={'native-image'}),
    'sirix-rest-api': module('bundles/sirix-rest-api', 'sirix-core', 'sirix-query'),
    'sirix-kotlin-api': module('bundles/sirix-kotlin-api', 'sirix-core'),
    'sirix-kotlin-cli': module('bundles/sirix-kotlin-cli', 'sirix-core', 'sirix-query'),
    'sirix-mcp': module('bundles/sirix-mcp', 'sirix-core', 'sirix-query'),
    'sirix-benchmarks': module('bundles/sirix-benchmarks', 'sirix-core', 'sirix-query'),
    'sirix-example': module('bundles/sirix-examples', 'sirix-core'),
    'sirix-pit-changed-lines': module('tools/pit-changed-lines'),
    'sirix-api-manifest': module('tools/api-manifest', 'sirix-core', 'sirix-query'),
}


def running(paths, event='pull_request', sonar=True, divided=False, modules=None):
    plan = ci_scope.decide(event, paths, MODULES if modules is None else modules, sonar, divided)
    return {name for name, entry in plan.items() if entry['run']}


# @Verifies("CONV-501")
class RuleTest(unittest.TestCase):

    def test_a_module_affects_the_jobs_that_test_it_or_what_depends_on_it(self):
        for path, expected in (
                ('bundles/sirix-core/src/main/java/A.java', EVERY),
                ('bundles/sirix-core/src/test/java/ATest.java', EVERY),
                ('bundles/sirix-core/README.md', EVERY),
                ('bundles/sirix-query/build.gradle', EVERY - CORE_TESTS),
                ('bundles/sirix-kotlin-cli/src/main/kotlin/A.kt',
                 EVERY - CORE_TESTS - {'TestRestApi', 'FirstProgram'}),
                ('bundles/sirix-kotlin-api/src/main/kotlin/A.kt',
                 EVERY - CORE_TESTS - {'TestRestApi', 'NativeImageTest', 'FirstProgram'}),
                ('bundles/sirix-rest-api/src/main/kotlin/A.kt',
                 EVERY - CORE_TESTS - {'TestPlatformsQuery', 'FirstProgram'}),
                ('bundles/sirix-mcp/src/main/java/A.java',
                 ALWAYS | MUTATION | {'Sonar', 'TestQuery'}),
                ('tools/pit-changed-lines/src/main/java/A.java',
                 ALWAYS | MUTATION | {'Sonar', 'TestQuery'}),
                ('tools/api-manifest/src/main/java/A.java',
                 ALWAYS | MUTATION | {'Sonar', 'TestQuery'}),
                ('bundles/sirix-examples/src/main/java/A.java', ALWAYS | MUTATION | {'Sonar'})):
            with self.subTest(path=path):
                self.assertEqual(running([path]), expected)

    def test_a_file_a_module_reads_affects_the_jobs_that_test_the_module(self):
        self.assertEqual(running(['spec/JAPI.md']),
                         ALWAYS | CORE_TESTS | QUERY_TESTS | {'FirstProgram'})
        self.assertEqual(running(['native-image/agent.sh']), EVERY)

    def test_text_affects_no_test_mutation_or_analysis_job(self):
        for path in ('README.md', 'docs/a/plot.svg', 'spec/CONV.md',
                     'spec/schemas/a.json', 'changelog.d/a.md', 'images/a.png', 'logo.png', 'LICENSE',
                     'DCO', '.github/evidence/a.json', '.github/pull_request_template.md',
                     '.github/ISSUE_TEMPLATE/bug.md', '.github/CODEOWNERS'):
            with self.subTest(path=path):
                self.assertEqual(running([path]), ALWAYS)

    def test_the_repositorys_tooling_affects_the_analysis_and_the_lane_that_reads_it(self):
        for path in ('.github/scripts/dco_signoff.py', '.github/scripts/tests/test_x.py',
                     '.github/workflows/dco.yml', '.github/workflows/nightly-bench.yml',
                     '.github/private-text-terms.txt', '.github/dependabot.yml',
                     'spec/tools/tests/test_spec_trace.py', 'tests/native/smoke.c',
                     'tests/release/test_a.py'):
            with self.subTest(path=path):
                self.assertEqual(running([path]), ALWAYS | {'Sonar'})
        for path in ('.github/scripts/pr_mutation.py', 'spec/tools/spec_trace.py'):
            with self.subTest(path=path):
                self.assertEqual(running([path]), ALWAYS | MUTATION | {'Sonar'})
        for path in ('.github/mutation-dispositions.toml',
                     '.github/mutation-test-associations.toml'):
            with self.subTest(path=path):
                self.assertEqual(running([path]), ALWAYS | MUTATION)

    def test_work_budget_probe_inputs_select_the_consuming_job_in_isolation(self):
        for path, expected in (
                ('docs/VERIFICATION.md', ALWAYS | {'TestQuery'}),
                ('.github/scripts/work_budget_selection.py', ALWAYS | {'Sonar', 'TestQuery'}),
                ('.github/scripts/work-budget-selection.gradle', ALWAYS | {'Sonar', 'TestQuery'}),
                ('.github/scripts/work_budget_inventory.json', ALWAYS | {'Sonar', 'TestQuery'})):
            with self.subTest(path=path):
                self.assertEqual(running([path]), expected)
                plan = ci_scope.decide('pull_request', [path], MODULES)
                self.assertEqual(plan['TestQuery']['reason'], f'{path} is a direct job input')
        self.assertEqual(running(['docs/operations.md']), ALWAYS)

    def test_smoke_test_inputs_run_the_job_that_consumes_them(self):
        for job, paths in (
                ('TestRestApi', ('tests/release/smoke.sh', 'tests/release/free-port.sh',
                                 'tests/release/smoke-jars.sh')),
                ('NativeImageTest', ('tests/native/check_executable.py',
                                     'tests/native/test_check_executable.py',
                                     'tests/native/cpu_features.py'))):
            for path in paths:
                with self.subTest(path=path):
                    self.assertEqual(running([path]), ALWAYS | {'Sonar', job})

    def test_every_file_of_the_first_program_runs_the_job_that_copies_it(self):
        listed = subprocess.run(['git', '-C', str(ROOT), 'ls-files', 'docs/examples/first-program'],
                                check=True, capture_output=True, text=True).stdout.split()
        # What a reader or Windows needs, and the script does not copy.
        beside = {'docs/examples/first-program/' + name
                  for name in ('.gitignore', 'README.md', 'gradlew.bat')}
        self.assertLess(beside, set(listed))
        for path in listed:
            with self.subTest(path=path):
                self.assertEqual(running([path]),
                                 ALWAYS | (set() if path in beside else {'FirstProgram'}))
        self.assertIn('FirstProgram', running(['tests/examples/first-program.sh']))

    def test_everything_else_affects_every_job(self):
        for path in ('build.gradle', 'settings.gradle', 'libraries.gradle', 'gradle.properties',
                     'gradle/pr-mutation.gradle', 'gradle/wrapper/gradle-wrapper.properties',
                     '.github/workflows/gradle.yml', '.github/scripts/ci_scope.py',
                     '.github/actions/setup-jdk/action.yml', 'docker-compose.yml', 'Dockerfile',
                     'justfile', 'include/sirix.h', 'bundles/sirix-gui/src/A.java',
                     'bundles/sirix-core2/A.java', 'new-directory/file', 'docsx/a.md', 'speculation',
                     '.gitattributes', 'eclipse/sirix-formatter.xml', 'README.md.sh'):
            with self.subTest(path=path):
                self.assertEqual(running([path]), EVERY)

    def test_no_changed_file_runs_every_job(self):
        self.assertEqual(running([]), EVERY)

    def test_another_event_runs_every_job_that_exists_for_it(self):
        platforms = {'TestPlatformsMacOS'}
        pull_request_only = {'ChangelogFragments', 'FrozenCorpus', 'PrivateText', 'EvidenceManifest'} | MUTATION
        for event, expected in (('push', EVERY - pull_request_only | platforms | {'Deploy'}),
                                ('schedule', EVERY - pull_request_only | platforms | {'Deploy'}),
                                ('workflow_dispatch', EVERY - pull_request_only | platforms)):
            with self.subTest(event=event):
                self.assertEqual(running(['README.md'], event), expected)
                self.assertEqual(running(['README.md'], event, divided=True), expected)

    def test_the_analysis_needs_its_secrets_and_the_parts_a_divided_change(self):
        core = ['bundles/sirix-core/src/main/java/A.java']
        self.assertFalse(ci_scope.decide('pull_request', core, MODULES)['MutationParts']['run'])
        self.assertEqual(running(core, sonar=False), EVERY - {'Sonar'})
        self.assertEqual(running(core, divided=True), EVERY | {'MutationParts'})
        self.assertEqual(running(['README.md'], divided=True), ALWAYS)

    def test_every_decision_says_why(self):
        plan = ci_scope.decide('pull_request', ['docs/a.md', 'bundles/sirix-mcp/A.java',
                                                'spec/JAPI.md'], MODULES)
        self.assertEqual(plan['TestQuery']['reason'], 'bundles/sirix-mcp/A.java is part of sirix-mcp')
        self.assertEqual(plan['TestCore']['reason'], 'sirix-core reads spec/JAPI.md')
        self.assertIn('not enabled', plan['Sonar']['reason'])
        self.assertIn('runs only for', plan['Deploy']['reason'])
        plan = ci_scope.decide('pull_request', ['docs/a.md', 'justfile'], MODULES)
        self.assertEqual(plan['TestCore']['reason'], 'justfile is outside the closed lists')
        plan = ci_scope.decide('pull_request', ['docs/a.md'], MODULES)
        self.assertIn('CONV-501', plan['TestCore']['reason'])


PATHS = st.sampled_from((
    'README.md', 'docs/a.md', 'spec/JAPI.md', 'spec/X.md', 'changelog.d/a.md', 'justfile',
    '.github/scripts/x.py', '.github/scripts/pr_mutation.py', '.github/mutation-dispositions.toml',
    '.github/workflows/gradle.yml', 'gradle/x.gradle', 'native-image/x',
    *(f'{value.directory}/src/A.java' for value in MODULES.values())))


# @Verifies("CONV-501")
class RulePropertyTest(unittest.TestCase):

    @given(st.lists(PATHS, min_size=1, max_size=6, unique=True))
    def test_the_jobs_of_a_change_are_those_of_its_files_together(self, paths):
        self.assertEqual(running(paths), set().union(*(running([path]) for path in paths)))

    @given(st.lists(PATHS, min_size=1, max_size=5, unique=True), PATHS)
    def test_a_further_file_never_takes_a_job_away(self, paths, more):
        self.assertLessEqual(running(paths), running(paths + [more]))

    @given(st.text(alphabet='abdocsre./-_mpg', min_size=1, max_size=20))
    def test_a_path_the_requirement_does_not_name_runs_everything(self, path):
        named = re.match(r'(docs|images|changelog\.d|spec)/.', path) \
            or re.fullmatch(r'[^/]+\.(md|png|svg)', path)
        self.assertEqual(running([path]) == EVERY, not named)

    @given(st.dictionaries(st.sampled_from('abcdefg'), st.sets(st.sampled_from('abcdefg')),
                           min_size=1), st.data())
    def test_the_closure_is_reachability(self, edges, data):
        edges = {name: {other for other in others if other in edges} for name, others in edges.items()}
        modules = {name: module(name, *others) for name, others in edges.items()}
        start = data.draw(st.sampled_from(sorted(edges)))
        reached = {start}
        for _ in edges:
            reached |= {other for name in reached for other in edges[name]}
        self.assertEqual(ci_scope.closure(modules, [start]), reached)


# @Verifies("CONV-501")
class ReadersTest(unittest.TestCase):
    """Clause 2: a module reads what its sources name as a path outside the module."""

    UP = 'Path d = d.getParent();\n'

    def modules(self, source, settings=None, script='', suffix='java'):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            for path in ('spec/JAPI.md', 'spec/CONV.md', 'docs/a.md', 'docs/sub/b.md', 'README.md'):
                (root / path).parent.mkdir(parents=True, exist_ok=True)
                (root / path).write_text('text')
            (root / 'settings.gradle').write_text(settings or (
                "include(':a')\ninclude(':b')\n// include(':c')\n"
                "project(':a').projectDir = file('bundles/a')\n"
                "project(':b').projectDir = file('bundles/b')\n"))
            for name, text in (('a', script), ('b', "dependencies { api project(':a') }")):
                (root / 'bundles' / name / 'src/test').mkdir(parents=True)
                (root / 'bundles' / name / 'build.gradle').write_text(text)
            (root / f'bundles/a/src/test/T.{suffix}').write_text(source)
            return ci_scope.read_modules(root)

    def reads(self, source, path, **options):
        return ci_scope.reads(self.modules(source, **options)['a'], path)

    def test_the_dependencies_come_from_the_build_scripts(self):
        modules = self.modules('')
        self.assertEqual({name: value.dependencies for name, value in modules.items()},
                         {'a': frozenset(), 'b': frozenset({'a'})})
        for script in ("project(path: ':a', configuration: 'testArtifacts')", 'project(":a")',
                       "dependsOn ':a:testJar'"):
            with self.subTest(script=script):
                self.assertEqual(self.modules('', script='')['b'].dependencies, {'a'})

    def test_a_named_file_a_named_directory_and_nothing_else_is_read(self):
        for source, path, expected in (
                (self.UP + 'd.resolve("docs/a.md")', 'docs/a.md', True),
                (self.UP + 'd.resolve("docs")', 'docs/a.md', True),
                (self.UP + 'd.resolve("docs/")', 'docs/sub/b.md', True),
                (self.UP + 'd.resolve("spec").resolve("JAPI.md")', 'spec/JAPI.md', True),
                (self.UP + 'd.resolve("spec").resolve("JAPI.md")', 'spec/CONV.md', False),
                (self.UP + 'Files.list(d.resolve("spec")); "JAPI.md"', 'spec/CONV.md', True),
                (self.UP + 'd.resolve("spec").resolve("GONE.md")', 'spec/CONV.md', True),
                (self.UP + '"the docs say so"', 'docs/a.md', False),
                (self.UP + 'd.resolve("doc")', 'docs/a.md', False),
                ('Path.of("../../docs/a.md")', 'docs/a.md', False),
                ('Path.of("..", "..", "docs")', 'docs/a.md', True),
                (self.UP + 'd.resolve("docs/sub").resolve("b.md")', 'docs/sub/c.md', True),
                ('Path.of("..", "docs", "a.md")', 'docs/b.md', False),
                ('Path.of("..", "docs", "a.md")', 'docs/a.md', True),
                ('assertEquals("README.md", name)', 'README.md', False),
                (self.UP + '"README.md"', 'README.md', True)):
            with self.subTest(source=source, path=path):
                self.assertEqual(self.reads(source, path), expected)

    def test_kotlin_and_build_scripts_are_read_too(self):
        self.assertTrue(self.reads('dir.parent.resolve("docs")', 'docs/a.md', suffix='kt'))
        self.assertTrue(self.reads('', 'docs/a.md', script='rootProject.file(\'docs/a.md\')'))
        self.assertTrue(self.reads('', 'docs/a.md', script='fileTree("$rootDir/x"); "docs"'))
        self.assertFalse(self.reads(self.UP + '"docs"', 'docs/a.md', suffix='json'))

    def test_a_project_without_a_literal_directory_stops_the_rule(self):
        for settings, named in (("include(':a')\n", ': a$'),
                                ("project(':a').projectDir = file('bundles/a')\n", ': a$'),
                                ("include(':a')\nproject(':a').projectDir = file(where)\n", ': a$'),
                                ('nothing', '')):
            with self.subTest(settings=settings), self.assertRaisesRegex(ValueError, named):
                self.modules('', settings=settings)


# @Verifies("CONV-501")
# @Verifies("CONV-502")
class CommandLineTest(unittest.TestCase):

    def repository(self, temp):
        root = Path(temp) / 'repository'
        for name, value in MODULES.items():
            (root / value.directory / 'src').mkdir(parents=True)
            (root / value.directory / 'build.gradle').write_text('')
        (root / 'settings.gradle').write_text(''.join(
            f"include(':{name}')\nproject(':{name}').projectDir = file('{value.directory}')\n"
            for name, value in MODULES.items()))
        (root / 'bundles/sirix-core/moved.md').write_text('keeps its content when it moves\n' * 9)
        self.git(root, 'init', '-q', '-b', 'main')
        self.commit(root)
        return root

    @staticmethod
    def git(root, *arguments):
        return subprocess.run(['git', '-C', str(root), '-c', 'user.name=t', '-c', 'user.email=t@t',
                               '-c', 'commit.gpgsign=false', *arguments], check=True,
                              capture_output=True, text=True).stdout.strip()

    def commit(self, root):
        self.git(root, 'add', '-A')
        self.git(root, 'commit', '-q', '--allow-empty', '-m', 'c')
        return self.git(root, 'rev-parse', 'HEAD')

    def run_main(self, *arguments, **environment):
        with tempfile.TemporaryDirectory() as temp:
            files = {name: str(Path(temp) / name) for name in ('GITHUB_OUTPUT', 'GITHUB_STEP_SUMMARY')}
            if arguments[0] == 'verdict':
                evidence = Path(temp) / 'jobs.json'
                needs = json.loads(environment['NEEDS'])
                evidence.write_text(json.dumps([{'jobs': [
                    {'name': check, 'conclusion': need['result'], 'status': 'completed',
                     'run_id': 42, 'run_attempt': 1}
                    for name, need in needs.items() if name in ci_scope.JOBS
                    for check in ci_scope.JOBS[name].checks]}]))
                arguments = (*arguments, '--jobs', evidence)
                environment.update(GITHUB_RUN_ID='42', GITHUB_RUN_ATTEMPT='1')
            out, err = io.StringIO(), io.StringIO()
            with patch.dict(os.environ, {**files, **environment}), contextlib.redirect_stdout(out), \
                    contextlib.redirect_stderr(err):
                code = ci_scope.main([str(value) for value in arguments])
            read = {name: Path(path).read_text() if Path(path).exists() else ''
                    for name, path in files.items()}
        outputs = dict(line.split('=', 1) for line in read['GITHUB_OUTPUT'].splitlines())
        return code, outputs, read['GITHUB_STEP_SUMMARY'], err.getvalue()

    def test_the_plan_judges_the_files_since_the_merge_base(self):
        with tempfile.TemporaryDirectory() as temp:
            root = self.repository(temp)
            self.git(root, 'checkout', '-q', '-b', 'topic')
            (root / 'docs').mkdir()
            (root / 'docs/übersicht of all.md').write_text('text')
            self.commit(root)
            # Neither a file that is not committed nor a commit of main is a change of the topic.
            self.git(root, 'checkout', '-q', 'main')
            (root / 'justfile').write_text('main moved on')
            base = self.commit(root)
            self.git(root, 'checkout', '-q', 'topic')
            (root / 'settings.gradle').write_text((root / 'settings.gradle').read_text() + '// x\n')
            arguments = ('plan', '--event', 'pull_request', '--base-sha', base, '--root', root)
            code, outputs, summary, _ = self.run_main(*arguments)
            self.assertEqual((code, outputs['TestCore'], outputs['Build']), (0, 'false', 'true'))
            self.assertEqual(json.loads(outputs['plan'])['TestCore']['run'], False)
            self.assertIn('| TestCore | no | no changed file can affect it (CONV-501) |', summary)
            self.assertIn('| Build | yes | every change affects it |', summary)
            # A file that leaves a module affects the module it left, whatever is listed before it.
            (root / '.github/evidence').mkdir(parents=True)
            (root / '.github/evidence/a.json').write_text('{}')
            self.git(root, 'checkout', '-q', 'settings.gradle')
            self.git(root, 'mv', 'bundles/sirix-core/moved.md', 'docs/moved.md')
            self.commit(root)
            _, outputs, summary, _ = self.run_main(*arguments)
            self.assertEqual(outputs['TestCore'], 'true')
            self.assertIn('| bundles/sirix-core/moved.md is part of sirix-core |', summary)

    def test_the_plan_of_this_repository_is_printed(self):
        head = self.git(ROOT, 'rev-parse', 'HEAD')
        out = io.StringIO()
        with patch.dict(os.environ, {'GITHUB_OUTPUT': '', 'GITHUB_STEP_SUMMARY': ''}), \
                contextlib.redirect_stdout(out):
            code = ci_scope.main(['plan', '--event', 'pull_request', '--base-sha', head])
        plan = json.loads(out.getvalue())
        self.assertEqual((code, set(plan)), (0, set(ci_scope.JOBS)))
        self.assertEqual(plan['TestCore'], {'run': True, 'reason': 'no changed path was found'})

    def test_parts_and_analysis_reach_the_plan(self):
        with tempfile.TemporaryDirectory() as temp:
            root = self.repository(temp)
            base = self.git(root, 'rev-parse', 'HEAD')
            (root / 'justfile').write_text('x')
            self.commit(root)
            for parts, sonar, expected in (('', 'false', ('false', 'false')),
                                           ('[]', 'true', ('false', 'true')),
                                           ('[{"part": "1/2"}]', 'false', ('true', 'false'))):
                with self.subTest(parts=parts):
                    _, outputs, _, _ = self.run_main(
                        'plan', '--event', 'pull_request', '--base-sha', base, '--root', root,
                        '--parts', parts, '--sonar', sonar)
                    self.assertEqual((outputs['MutationParts'], outputs['Sonar']), expected)

    def test_a_rule_that_cannot_be_evaluated_fails_and_plans_nothing(self):
        with tempfile.TemporaryDirectory() as temp:
            root = self.repository(temp)
            base = self.git(root, 'rev-parse', 'HEAD')
            for arguments in ((), ('--base-sha', ''), ('--base-sha', 'main'), ('--base-sha', '0' * 40),
                              ('--base-sha', base, '--parts', '[')):
                with self.subTest(arguments=arguments):
                    code, outputs, _, error = self.run_main(
                        'plan', '--event', 'pull_request', '--root', root, *arguments)
                    self.assertEqual((code, outputs), (2, {}))
                    self.assertTrue(error.startswith('ci_scope: '), error)

    def test_a_module_the_build_does_not_include_stops_the_rule(self):
        with self.assertRaisesRegex(ValueError, 'sirix-mcp'):
            running(['bundles/sirix-core/A.java'],
                    modules={name: value for name, value in MODULES.items() if name != 'sirix-mcp'})

    def test_another_event_needs_no_base(self):
        code, outputs, _, _ = self.run_main('plan', '--event', 'push', '--base-sha', '',
                                            '--sonar', 'true')
        self.assertEqual((code, outputs['TestCore'], outputs['Deploy']), (0, 'true', 'true'))

    def verdict(self, plan, results, *options):
        needs = {name: {'result': result, 'outputs': {}} for name, result in results.items()}
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / 'verdict.json'
            code, _, summary, error = self.run_main('verdict', '--output', output, *options,
                                                    PLAN=plan, NEEDS=json.dumps(needs))
            return code, json.loads(output.read_text()) if output.exists() else None, summary, error

    def test_the_verdict_is_written_for_people_and_for_scripts(self):
        plan = ci_scope.decide('pull_request', ['docs/a.md'], MODULES)
        results = {name: 'success' if entry['run'] else 'skipped' for name, entry in plan.items()}
        code, document, summary, _ = self.verdict(json.dumps(plan), results)
        self.assertEqual((code, document['passed']), (0, True))
        self.assertEqual(document['checks']['Test sirix-core (non-index)'],
                         {'job': 'TestCore', 'state': 'left out',
                          'reason': 'no changed file can affect it (CONV-501)'})
        self.assertIn('| Test sirix-core (non-index) | left out |', summary)
        code, document, summary, _ = self.verdict(
            json.dumps(plan), {**results, 'MutationTesting': 'failure', 'Build': 'failure'},
            '--advisory', 'MutationTesting')
        self.assertEqual((code, document['passed']), (1, False))
        self.assertIn('## CI verdict (CONV-502)\n\nFAILED. ', summary)

    def test_a_failure_that_github_hides_is_still_a_failure(self):
        plan = ci_scope.decide('push', [], {}, sonar=True)
        for result, outputs, expected in (('success', {'outcome': 'failure'}, 'failed'),
                                          ('success', {'outcome': ''}, 'failed'),
                                          ('success', {'outcome': 'success'}, 'passed'),
                                          ('success', {'plan': '{}'}, 'passed'),
                                          ('failure', {'outcome': 'success'}, 'failed'),
                                          ('cancelled', {'outcome': 'failure'}, 'not judged'),
                                          ('skipped', {}, 'not judged')):
            needs = {name: {'result': 'success' if entry['run'] else 'skipped'}
                     for name, entry in plan.items()}
            needs['Build'] = {'result': result, 'outputs': outputs}
            with self.subTest(result=result, outputs=outputs), \
                    tempfile.TemporaryDirectory() as temp:
                output = Path(temp) / 'verdict.json'
                code, *_ = self.run_main('verdict', '--output', output, PLAN=json.dumps(plan),
                                         NEEDS=json.dumps(needs))
                state = json.loads(output.read_text())['checks']['Compile and package']['state']
                self.assertEqual((state, code), (expected, int(expected != 'passed')))

    def test_without_a_plan_every_job_counts_as_planned(self):
        results = {name: 'skipped' for name in ci_scope.JOBS}
        for plan in ('', 'null'):
            code, document, _, _ = self.verdict(plan, {**results, 'Build': 'failure'})
            self.assertEqual(code, 1)
            self.assertEqual({value['state'] for value in document['checks'].values()},
                             {'failed', 'not judged'})

    def test_without_a_plan_a_passed_job_is_passed(self):
        results = {name: 'success' for name in ci_scope.JOBS}
        code, document, summary, _ = self.verdict('', results)
        self.assertEqual((code, document['passed']), (0, True))
        self.assertIn(f"\n\nPassed. passed: {len(document['checks'])}, left out: 0, failed: 0, "
                      'not judged: 0.\n', summary)

    def test_failures_that_are_advisory_are_named_and_do_not_fail_the_verdict(self):
        plan = ci_scope.decide('pull_request', [], MODULES, sonar=True, divided=True)
        results = {name: 'success' if entry['run'] else 'skipped' for name, entry in plan.items()}
        results.update(MutationTesting='failure', MutationTestingRest='cancelled')
        code, document, summary, _ = self.verdict(
            json.dumps(plan), results, '--advisory', 'MutationTestingRest',
            '--advisory', 'MutationTesting')
        self.assertEqual((code, document['passed']), (0, True))
        for check, state in (('PIT changed-source mutation testing', 'failed'),
                             ('PIT changed-source mutation testing (REST with Keycloak)',
                              'not judged')):
            self.assertEqual((document['checks'][check]['state'],
                              document['checks'][check]['advisory']), (state, True))
            self.assertIn(f'| {check} | {state} (advisory) |', summary)
        results['TestCore'] = 'failure'
        code, document, summary, _ = self.verdict(json.dumps(plan), results,
                                                  '--advisory', 'MutationTesting')
        self.assertEqual((code, document['passed']), (1, False))
        self.assertIs(document['checks']['Test sirix-core (non-index)']['advisory'], False)
        self.assertIn('| Test sirix-core (non-index) | failed | ', summary)

    def test_a_reason_cannot_break_the_table(self):
        plan = {name: {'run': True, 'reason': 'x|y<z is changed'} for name in ci_scope.JOBS}
        checks, failing = judge_uniform_fixture(plan, {name: 'success' for name in ci_scope.JOBS})
        for text in (ci_scope.format_plan(plan), ci_scope.format_verdict(checks, failing)):
            self.assertIn('| x&#124;y&lt;z is changed |', text)

    def test_a_result_the_table_does_not_know_stops_the_verdict(self):
        plan = ci_scope.decide('push', [], {})
        code, document, _, error = self.verdict(json.dumps(plan), {'Build': 'success'})
        self.assertEqual((code, document), (2, None))
        self.assertIn('TestCore', error)
        plan['NewJob'] = {'run': True, 'reason': 'x'}
        code, document, _, error = self.verdict(json.dumps(plan), dict.fromkeys(plan, 'success'))
        self.assertEqual((code, document), (2, None))
        self.assertTrue(error.endswith(' NewJob\n'), error)

    def test_an_incomplete_command_line_is_refused(self):
        for arguments in ((), ('plan',), ('plan', '--event', 'push', '--sonar', 'perhaps'),
                          ('verdict',), ('verdict', '--output', 'x', '--advisory', 'NoSuchJob')):
            with self.subTest(arguments=arguments), self.assertRaises(SystemExit) as refused, \
                    contextlib.redirect_stderr(io.StringIO()):
                ci_scope.main(list(arguments))
            self.assertEqual(refused.exception.code, 2)


RESULTS = st.sampled_from(('success', 'failure', 'cancelled', 'skipped'))


# @Verifies("CONV-502")
class VerdictTest(unittest.TestCase):

    @given(st.fixed_dictionaries({name: st.tuples(st.booleans(), RESULTS) for name in ci_scope.JOBS}),
           st.sets(st.sampled_from(sorted(ci_scope.JOBS))))
    def test_each_check_has_the_one_state_the_requirement_gives_it(self, jobs, advisory):
        plan = {name: {'run': run, 'reason': 'why'} for name, (run, _) in jobs.items()}
        checks, failing = judge_uniform_fixture(plan, {name: result for name, (_, result) in jobs.items()},
                                         advisory)
        self.assertEqual(sorted(checks), sorted(itertools.chain.from_iterable(
            job.checks for job in ci_scope.JOBS.values())))
        for check, value in checks.items():
            run, result = jobs[value['job']]
            expected = {'success': 'passed', 'failure': 'failed', 'cancelled': 'not judged',
                        'skipped': 'not judged' if run else 'left out'}[result]
            self.assertEqual(value['state'], expected)
            self.assertEqual(check in failing, expected in ('failed', 'not judged')
                             and value['job'] not in advisory)

    def test_a_skipped_job_whose_prerequisite_failed_is_not_left_out(self):
        plan = ci_scope.decide('push', [], {}, sonar=True)
        results = {name: 'success' if entry['run'] else 'skipped' for name, entry in plan.items()}
        self.assertEqual(judge_uniform_fixture(plan, results)[1], [])
        results.update(Build='failure', TestCore='skipped')
        checks, failing = judge_uniform_fixture(plan, results)
        self.assertEqual(checks['Test sirix-core (non-index)']['state'], 'not judged')
        self.assertIn('Test sirix-core (non-index)', failing)


def load(path):
    # BaseLoader keeps the Actions trigger key "on" and every version a string.
    return yaml.load(path.read_text(), Loader=yaml.BaseLoader)


def combinations(job):
    matrix = job.get('strategy', {}).get('matrix', {})
    if isinstance(matrix.get('include'), str):
        return [{}]  # computed at run time: one entry stands for all
    axes = {name: values for name, values in matrix.items() if name != 'include'}
    crossed = [dict(zip(axes, values)) for values in itertools.product(*axes.values())] if axes else []
    return (crossed + matrix.get('include', [])) or [{}]


def fill(text, combination):
    def value(match):
        found = combination
        for name in match[1].split('.'):
            found = found[name]
        return found
    return re.sub(r'\$\{\{ matrix\.([\w.]+) \}\}', value, text) if combination else text


# @Verifies("CONV-501")
# @Verifies("CONV-502")
class RepositoryTest(unittest.TestCase):
    """The rule's table against the workflow it decides for."""

    @classmethod
    def setUpClass(cls):
        cls.jobs = load(WORKFLOWS / 'gradle.yml')['jobs']
        cls.verdict = cls.jobs.pop('Verdict')
        cls.modules = ci_scope.read_modules(ROOT)

    def test_the_table_names_every_job_and_every_check(self):
        self.assertEqual(set(ci_scope.JOBS), set(self.jobs))
        for name, job in self.jobs.items():
            with self.subTest(job=name):
                names = [fill(job['name'], combination) for combination in combinations(job)]
                if name == 'MutationParts':
                    names = [names[0].partition(' (')[0]]
                self.assertEqual(sorted(ci_scope.JOBS[name].checks), sorted(names))

    def test_every_job_the_rule_can_leave_out_asks_the_rule(self):
        for name, job in ci_scope.JOBS.items():
            condition = self.jobs[name].get('if', '')
            with self.subTest(job=name):
                ruled = job.event != ci_scope.NOT_PULL_REQUEST and bool(
                    job.modules or job.mutation or job.code)
                terms = []
                if name in {'MutationTesting', 'MutationTestingRest'}:
                    terms = ["!cancelled()", "github.event_name == 'pull_request'",
                             "needs.Build.result == 'success'", "needs.PythonTooling.result == 'success'"]
                elif name == 'Sonar':
                    terms = ["!cancelled()", "needs.Build.result == 'success'"]
                elif name == 'Deploy':
                    terms = ["github.repository_owner == 'sirixdb'",
                             "(github.event_name == 'push' || github.event_name == 'schedule')"]
                elif job.event:
                    operator = '==' if job.event == ci_scope.PULL_REQUEST else '!='
                    terms = [f"github.event_name {operator} 'pull_request'"]
                if ruled:
                    terms.append(f"needs.Build.outputs.{name} == 'true'")
                    needs = self.jobs[name]['needs']
                    self.assertIn('Build', [needs] if isinstance(needs, str) else needs)
                    self.assertEqual(self.jobs['Build']['outputs'][name],
                                     f'${{{{ steps.scope.outputs.{name} }}}}')
                if name == 'Sonar':
                    terms.extend(["!contains(needs.*.result, 'failure')",
                                  "!contains(needs.*.result, 'cancelled')"])
                self.assertEqual(expression(condition), expression(' && '.join(terms)))

    def test_the_table_holds_every_module_a_jobs_commands_name(self):
        for name, job in ci_scope.JOBS.items():
            if job.modules is None:
                continue
            named = set()
            for combination in combinations(self.jobs[name]):
                for step in self.jobs[name]['steps']:
                    command = fill(step.get('run', ''), combination)
                    named |= {token.split(':')[1] for argv in commands(command)
                              if argv[0] == './gradlew' for token in argv[1:]
                              if re.fullmatch(r':[\w-]+:[\w]+', token)}
            with self.subTest(job=name):
                self.assertTrue(named)
                self.assertEqual(set(job.modules), named & set(self.modules))

    def test_every_included_module_is_known_with_its_dependencies(self):
        self.assertEqual(self.modules['sirix-core'].dependencies, frozenset())
        for name in ('sirix-query', 'sirix-rest-api', 'sirix-kotlin-cli', 'sirix-mcp',
                     'sirix-kotlin-api', 'sirix-benchmarks', 'sirix-example'):
            self.assertIn('sirix-core', self.modules[name].dependencies)
        self.assertTrue(ci_scope.reads(self.modules['sirix-core'],
                                       'spec/JAPI-stable-api-manifest.md'))
        self.assertTrue(ci_scope.reads(self.modules['sirix-core'], 'spec/FMT-corpus-inventory.md'))
        self.assertTrue(ci_scope.reads(self.modules['sirix-query'],
                                       'docs/cost-based-optimizer-design.md'))
        self.assertFalse(ci_scope.reads(self.modules['sirix-core'], 'spec/CONV-conventions.md'))

    def test_the_verdict_waits_for_every_job_and_runs_whatever_they_did(self):
        self.assertEqual(set(self.verdict['needs']), set(self.jobs))
        self.assertEqual(self.verdict['if'], '${{ !cancelled() }}')
        self.assertEqual(self.verdict['name'], 'CI verdict')
        self.assertNotIn('continue-on-error', self.verdict)

    def test_a_judging_job_that_may_fail_quietly_reports_its_own_outcome(self):
        quiet = {name for name, job in self.jobs.items() if 'continue-on-error' in job}
        # A part gives no verdict: its lane's job fails when the part left no usable evidence.
        self.assertEqual(quiet, {'MutationTesting', 'MutationTestingRest', 'MutationParts'})
        for name in quiet - {'MutationParts'}:
            steps = {step.get('id'): step.get('run', '') for step in self.jobs[name]['steps']}
            with self.subTest(job=name):
                for step, action in (('judge', 'judge'), ('analysis', 'run')):
                    executable = list(commands(steps[step]))
                    self.assertEqual(len(executable), 1)
                    self.assertEqual(executable[0][:3],
                                     ['python3', '.github/scripts/pr_mutation.py', action])
                self.assertEqual(self.jobs[name]['outputs']['outcome'],
                                 "${{ (steps.judge.outcome == 'success' || steps.analysis.outcome == "
                                 "'success') && 'success' || 'failure' }}")

    def test_the_mutation_jobs_and_the_parts_name_the_same_modules(self):
        sys.path.insert(0, str(SCRIPTS))
        import pr_mutation
        for name, artifact in (('MutationTesting', 'pr-mutation'),
                               ('MutationTestingRest', 'pr-mutation-rest')):
            selected = [argv for step in self.jobs[name]['steps']
                        for argv in commands(step.get('run', ''))
                        if argv[:2] == ['python3', '.github/scripts/pr_mutation.py']
                        and argv[2] in ('run', 'judge')]
            with self.subTest(job=name):
                self.assertEqual(sorted(argv[2] for argv in selected), ['judge', 'run'])
                for argv in selected:
                    for key, modules in pr_mutation.LANES[artifact].items():
                        self.assertEqual([argv[i + 1] for i, token in enumerate(argv) if token == f'--{key}'], list(modules))
                    self.assertEqual(argv[argv.index('--output') + 1], f'$RUNNER_TEMP/{artifact}')



@dataclass(frozen=True)
class ArtifactUpload:
    name: str
    replace: bool

    def publish(self, artifacts, contents):
        if self.name in artifacts and not self.replace:
            raise ValueError('artifact already exists: ' + self.name)
        artifacts[self.name] = contents


class ArtifactRetryTest(unittest.TestCase):
    """CONV-502, CONV-207, FMT-406: effective inputs under the pinned upload contract."""

    def parts(self):
        import pr_mutation
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp)
            modules = {'sirix-core': ['A.java'], 'sirix-rest-api': ['B.java']}
            # One line more than the largest number of parts can hold at their ordinary size, so that
            # both lanes are divided into as many parts as a change can have.
            lines = list(range(1, pr_mutation.PART_LIMIT * pr_mutation.PART_LINES + 2))
            changed = {'sirix-core': {'A.java': lines}, 'sirix-rest-api': {'B.java': lines}}
            (output / 'selection.json').write_text(json.dumps({'modules': modules, 'changed_lines': changed}))
            return pr_mutation.list_parts(output)

    def uploads(self, workflow, parts):
        found = {}
        for job_name, job in workflow['jobs'].items():
            entries = parts if job_name == 'MutationParts' else combinations(job)
            for entry in entries:
                producer = json.dumps({key: value for key, value in entry.items() if key != 'artifact'}, sort_keys=True)
                for index, step in enumerate(job['steps']):
                    if not step.get('uses', '').startswith('actions/upload-artifact@'):
                        continue
                    inputs = step['with']
                    name = fill(inputs['name'], entry)
                    self.assertNotIn('${{', name)
                    replace = inputs.get('overwrite', 'false').lower()
                    self.assertIn(replace, ('true', 'false'))
                    found[(job_name, producer, index)] = ArtifactUpload(name, replace == 'true')
        return found

    def test_artifact_names_are_unique_stable_and_match_their_consumers(self):
        import pr_mutation
        parts = self.parts()
        core = self.uploads(load(WORKFLOWS / 'gradle.yml'), parts)
        digest = self.uploads(load(WORKFLOWS / 'format-corpus.yml'), [])
        self.assertEqual(core, self.uploads(load(WORKFLOWS / 'gradle.yml'), list(reversed(parts))))
        self.assertEqual(len(core), len({upload.name for upload in core.values()}))
        self.assertEqual({upload.name for key, upload in core.items() if key[0] == 'Verdict'}, {'ci-verdict'})
        self.assertEqual({upload.name for key, upload in core.items() if key[0] == 'MutationParts'},
                         {f'{lane}-part-{number}' for lane in ('pr-mutation', 'pr-mutation-rest')
                          for number in range(1, pr_mutation.PART_LIMIT + 1)})
        self.assertEqual({upload.name for upload in digest.values()},
                         {'corpus-ubuntu-latest', 'corpus-ubuntu-24.04-arm',
                          'corpus-macos-latest', 'corpus-windows-latest'})

    def test_retry_replaces_each_producers_artifact_without_changing_siblings(self):
        for file in ('gradle.yml', 'format-corpus.yml'):
            uploads = self.uploads(load(WORKFLOWS / file), self.parts())
            for producer, upload in uploads.items():
                with self.subTest(workflow=file, producer=producer):
                    artifacts = {'unrelated-sibling': 'keep'}
                    for sibling in uploads.values():
                        sibling.publish(artifacts, 'attempt-one')
                    expected = {**artifacts, upload.name: 'attempt-two'}
                    upload.publish(artifacts, 'attempt-two')
                    self.assertEqual(artifacts, expected)


class RetryEvidenceTest(unittest.TestCase):
    RUN = 42
    CORE = ('Test sirix-core (hot-property)', 'Test sirix-core (remaining-index)',
            'Test sirix-core (storage)', 'Test sirix-core (non-index)')

    def record(self, name, attempt, conclusion='success', status='completed'):
        return {'name': name, 'run_id': self.RUN, 'run_attempt': attempt,
                'status': status, 'conclusion': conclusion}

    def verdict(self, pages, parts=()):
        plan = {name: {'run': name in ('TestCore', 'MutationParts') if parts else name == 'TestCore',
                       'reason': 'fixture'} for name in ci_scope.JOBS}
        needs = {name: {'result': 'success' if entry['run'] else 'skipped'} for name, entry in plan.items()}
        with tempfile.TemporaryDirectory() as temp:
            evidence, output = Path(temp) / 'jobs.json', Path(temp) / 'verdict.json'
            evidence.write_text(json.dumps(pages))
            with patch.dict(os.environ, {'PLAN': json.dumps(plan), 'NEEDS': json.dumps(needs),
                            'GITHUB_RUN_ID': '42', 'GITHUB_RUN_ATTEMPT': '2',
                            'MUTATION_PARTS': json.dumps(parts), 'GITHUB_STEP_SUMMARY': ''}), \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                code = ci_scope.main(['verdict', '--jobs', str(evidence), '--output', str(output)])
            return code, json.loads(output.read_text()) if output.exists() else None

    def test_partial_retry_retains_successful_siblings_across_pages(self):
        pages = [{'jobs': [self.record(self.CORE[0], 2)]}, {'jobs': [
            self.record(self.CORE[0], 1, 'failure'), *(self.record(name, 1) for name in self.CORE[1:])]}]
        code, result = self.verdict(pages)
        self.assertEqual(code, 0)
        self.assertTrue(result['passed'])
        self.assertEqual([result['checks'][name]['state'] for name in self.CORE], ['passed'] * len(self.CORE))

    def test_newer_bad_or_incomplete_evidence_never_falls_back_to_success(self):
        for conclusion, status, expected in (('failure', 'completed', 'failed'),
                ('skipped', 'completed', 'not judged'),
                ('cancelled', 'completed', 'not judged'), (None, 'in_progress', 'not judged'),
                ('success', 'queued', 'not judged'), (None, 'completed', 'not judged')):
            with self.subTest(conclusion=conclusion, status=status):
                jobs = [self.record(name, 1) for name in self.CORE]
                jobs.append(self.record(self.CORE[0], 2, conclusion, status))
                code, result = self.verdict([{'jobs': jobs}])
                self.assertEqual(code, 1)
                self.assertEqual([result['checks'][name]['state'] for name in self.CORE],
                                 [expected] + ['passed'] * (len(self.CORE) - 1))

    def test_missing_check_cannot_make_a_clean_result(self):
        for missing in self.CORE:
            with self.subTest(missing=missing):
                jobs = [self.record(name, 2) for name in self.CORE if name != missing]
                code, result = self.verdict([{'jobs': jobs}])
                self.assertEqual(code, 1)
                self.assertEqual(result['checks'][missing]['state'], 'not judged')

    def test_unexpanded_matrix_records_do_not_abort_the_verdict(self):
        # CONV-502: these are skipped job placeholders, not individual check evidence.
        placeholders = [self.record(name, 2, 'skipped') for name in (
            'Cross-platform tests (${{ matrix.os }} / ${{ matrix.lane.name }})',
            'Test sirix-core (${{ matrix.lane }})',
            'Native Image (${{ matrix.module }})',
            'PIT analysis of a divided change (${{ matrix.lane }} ${{ matrix.part }})')]
        for missing in (False, True):
            with self.subTest(missing=missing):
                core = self.CORE[:-1] if missing else self.CORE
                pages = [{'jobs': [self.record(name, 1) for name in core] + placeholders},
                         {'jobs': placeholders}]
                code, result = self.verdict(pages)
                self.assertEqual(code, int(missing))
                self.assertEqual(result['checks'][self.CORE[-1]]['state'],
                                 'not judged' if missing else 'passed')

    def test_ambiguous_duplicate_foreign_and_future_records_are_rejected(self):
        base = [self.record(name, 1) for name in self.CORE]
        newer = self.record(self.CORE[0], 2)
        for bad in ([newer, newer], [{**newer, 'run_id': 43}],
                    [{**newer, 'run_attempt': 3}], [{**newer, 'run_attempt': None}],
                    [{key: value for key, value in newer.items() if key != 'run_attempt'}]):
            with self.subTest(bad=bad):
                self.assertEqual(self.verdict([{'jobs': base}, {'jobs': bad}])[0], 2)

    def test_same_retry_rule_applies_to_every_matrix_and_dynamic_part(self):
        parts = [{'lane': 'pr-mutation', 'part': '1/2'}, {'lane': 'pr-mutation', 'part': '2/2'}]
        names = [name for job in ci_scope.JOBS.values() if len(job.checks) > 1 for name in job.checks]
        names += ['PIT analysis of a divided change (pr-mutation 1/2)',
                  'PIT analysis of a divided change (pr-mutation 2/2)']
        expected = ['cancelled' if i % 2 == 0 else 'success' for i in range(len(names) - 2)]
        expected += ['cancelled', 'success']
        jobs = [self.record(name, 1) for name in names]
        jobs += [self.record(name, 2, outcome) for name, outcome in zip(names, expected) if outcome != 'success']
        found = ci_scope.latest_job_results([{'jobs': jobs}], self.RUN, 2, set(names))
        self.assertEqual([found[name] for name in names], expected)
        code, result = self.verdict([{'jobs': jobs}], parts)
        self.assertEqual(code, 1)
        self.assertEqual(result['checks'][names[-1]]['state'], 'passed')

    def test_workflow_fetches_all_attempts_for_this_run(self):
        """CONV-502 requires evidence fetching even when mutation failures are advisory.

        Observe the executed CLI arguments: a comment or unused options array cannot
        satisfy the requirement to acquire evidence before judging.
        """
        job = load(WORKFLOWS / 'gradle.yml')['jobs']['Verdict']
        boundary = '''python3() {
          printf '%s\\0' "$@" >> "$VERDICT_COMMANDS"
          printf '\\0' >> "$VERDICT_COMMANDS"
        }
        '''
        for blocking in ('true', 'false', None):
            with self.subTest(mutation_blocking=blocking), \
                    tempfile.TemporaryDirectory(dir=ROOT) as temp:
                capture = Path(temp) / 'commands'
                env = {**os.environ, 'RUNNER_TEMP': temp, 'VERDICT_COMMANDS': str(capture),
                       'MUTATION_BLOCKING': blocking}
                if blocking is None:
                    del env['MUTATION_BLOCKING']
                for step in job['steps']:
                    if 'run' in step:
                        result = subprocess.run(['bash', '--noprofile', '--norc', '-e', '-o',
                                                 'pipefail', '-c', boundary + step['run']],
                                                cwd=ROOT, env=env, capture_output=True, text=True)
                        self.assertEqual(result.returncode, 0, result.stderr)
                self.assertTrue(capture.exists(), 'the workflow must invoke the verdict CLI')
                calls = [record.split('\0') for record in capture.read_text().split('\0\0') if record]
                verdicts = [argv for argv in calls if argv[:2] == ['.github/scripts/ci_scope.py', 'verdict']]
                self.assertEqual(len(verdicts), 1)
                self.assertIn('--fetch-jobs', verdicts[0][2:])


class IndividualOutcomeTest(unittest.TestCase):
    def test_mixed_missing_and_cancelled_matrix_outcomes(self):
        plan = {name: {'run': True, 'reason': 'fixture'} for name in ci_scope.JOBS}
        aggregate = {name: 'success' for name in ci_scope.JOBS}
        aggregate['TestCore'] = 'failure'
        names = ci_scope.JOBS['TestCore'].checks
        checks, _ = ci_scope.judge(plan, aggregate)
        self.assertEqual([checks[name]['state'] for name in names], ['not judged'] * len(names))
        checks, _ = ci_scope.judge(plan, aggregate, individual={names[0]: 'failure', names[1]: 'success'})
        self.assertEqual([checks[name]['state'] for name in names], ['failed', 'passed', 'not judged', 'not judged'])
        checks, _ = ci_scope.judge(plan, aggregate, individual={names[0]: 'cancelled', names[1]: 'success'})
        self.assertEqual([checks[name]['state'] for name in names], ['not judged', 'passed', 'not judged', 'not judged'])

    def test_dynamic_parts_keep_their_own_advisory_outcomes(self):
        plan = {name: {'run': True, 'reason': 'fixture'} for name in ci_scope.JOBS}
        aggregate = {name: 'success' for name in ci_scope.JOBS}
        individual = {check: 'success' for job in ci_scope.JOBS.values() for check in job.checks}
        parts = [{'lane': 'pr-mutation', 'part': '1/2'}, {'lane': 'pr-mutation', 'part': '2/2'}]
        one = 'PIT analysis of a divided change (pr-mutation 1/2)'
        two = 'PIT analysis of a divided change (pr-mutation 2/2)'
        individual.update({one: 'failure', two: 'success'})
        checks, failing = ci_scope.judge(plan, aggregate, ['MutationParts'], individual, parts)
        self.assertEqual((checks[one]['state'], checks[two]['state']), ('failed', 'passed'))
        self.assertTrue(checks[one]['advisory'])
        self.assertEqual(failing, [])


def trigger_names(workflow):
    on = workflow['on']
    return {on} if isinstance(on, str) else set(on)


# @Verifies("CONV-503")
class SupersededRunTest(unittest.TestCase):
    """CONV-503, for every workflow of the repository."""

    GROUP = '${{ github.workflow }}-${{ github.event.pull_request.number || github.run_id }}'
    CANCEL = "${{ github.event_name == 'pull_request' }}"

    def test_a_new_push_cancels_the_older_run_of_its_pull_request_and_nothing_else(self):
        names = []
        for path in sorted(WORKFLOWS.glob('*.y*ml')):
            workflow = load(path)
            names.append(workflow['name'])
            groups = [workflow.get('concurrency'), *(job.get('concurrency')
                                                     for job in workflow['jobs'].values())]
            with self.subTest(workflow=path.name):
                if 'pull_request' in trigger_names(workflow):
                    self.assertEqual(groups[0], {'group': self.GROUP, 'cancel-in-progress': self.CANCEL})
                    groups = groups[1:]
                for group in filter(None, groups):
                    self.assertEqual(group['cancel-in-progress'], 'false')
        self.assertEqual(len(names), len(set(names)), 'two workflows would share a group')


# @Verifies("CONV-504")
class PlatformTest(unittest.TestCase):
    """CONV-504."""

    def test_core_lanes_are_checked_run_and_merged(self):
        jobs = load(WORKFLOWS / 'gradle.yml')['jobs']
        core = jobs['TestCore']
        lanes = ['hot-property', 'remaining-index', 'storage', 'non-index']
        self.assertCountEqual(core['strategy']['matrix']['lane'], lanes)
        self.assertEqual(core['timeout-minutes'], '35')
        invocation = next(step['run'] for step in core['steps'] if ':sirix-core:test' in step.get('run', ''))
        self.assertIn('-PcoreTestLane=${{ matrix.lane }}', invocation)
        self.assertNotIn('-PexcludeHeavyTests', invocation)
        self.assertTrue(any(':sirix-core:verifyCoreTestLanes' in step.get('run', '').split()
                            for step in jobs['Build']['steps']))
        merge = next(step['run'] for step in jobs['Sonar']['steps']
                     if ':sirix-core:jacocoMergedReport' in step.get('run', ''))
        self.assertCountEqual(re.search(r'for lane in ([^;]+);', merge)[1].split(), lanes)

    def test_cross_platform_core_jobs_use_the_complete_two_lane_partition(self):
        jobs = load(WORKFLOWS / 'gradle.yml')['jobs']
        for name in ('TestPlatformsCore', 'TestPlatformsMacOS'):
            job = jobs[name]
            for row in combinations(job):
                lane = row['lane']
                if lane['name'].startswith('core-'):
                    tasks = lane['tasks'].split()
                    self.assertIn('-PcoreTestLane=' + lane['name'].removeprefix('core-'), tasks)
                    self.assertTrue(any('${{ matrix.lane.tasks }} -PexcludeHeavyTests=true'
                                        in step.get('run', '') for step in job['steps']))

    def test_cross_platform_index_lane_includes_the_rebalanced_package_trees(self):
        build = (ROOT / 'bundles/sirix-core/build.gradle').read_text(encoding='utf-8')
        packages = re.search(r'def platformIndexClasses = \[([^\]]+)\]\.collect', build)
        self.assertIsNotNone(packages)
        self.assertCountEqual(re.findall(r"'([^']+)'", packages[1]),
                              ['index', 'axis', 'diff', 'settings'])
        self.assertIn("'index': new PatternSet().include(platformIndexClasses)", build)
        self.assertIn("'non-index': new PatternSet().exclude(platformIndexClasses)", build)

    def test_the_lanes_of_each_platform_on_a_pull_request_and_on_main(self):
        def lanes(event):
            plan = ci_scope.decide(event, [], {})
            return {re.fullmatch(r'Cross-platform tests \((.+) / (.+)\)', check).groups()
                    for name, entry in plan.items() if entry['run'] and name.startswith('TestPlatforms')
                    for check in ci_scope.JOBS[name].checks}
        every = set(itertools.product(('macos-latest', 'windows-latest', 'ubuntu-24.04-arm'),
                                      ('core-index', 'core-non-index', 'query')))
        self.assertEqual(lanes('push'), every)
        self.assertEqual(lanes('schedule'), every)
        self.assertEqual(lanes('pull_request'),
                         every - {('macos-latest', 'core-index'), ('macos-latest', 'query')})

    def test_the_three_platform_jobs_run_the_same_steps(self):
        jobs = load(WORKFLOWS / 'gradle.yml')['jobs']
        first = jobs['TestPlatformsCore']
        for name in ('TestPlatformsQuery', 'TestPlatformsMacOS'):
            for key in ('steps', 'env', 'timeout-minutes', 'runs-on', 'needs'):
                self.assertEqual(jobs[name][key], first[key])


if __name__ == '__main__':
    unittest.main()
