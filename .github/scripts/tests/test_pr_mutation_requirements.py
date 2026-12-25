"""Requirement-derived tests in the PR mutation lane (CONV-406)."""
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest

SPEC = importlib.util.spec_from_file_location(
    'pr_mutation', Path(__file__).resolve().parents[1] / 'pr_mutation.py')
pr_mutation = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(pr_mutation)
sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_pr_mutation import class_bytes  # noqa: E402
# The fixture's `select` and `run` drive their own copy of the script, not `pr_mutation` above.
from test_pr_mutation_comment_only import history  # noqa: E402


# @Verifies("CONV-406")
class RequirementTestsTest(unittest.TestCase):

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.output = Path(directory.name) / 'output'
        self.output.mkdir()
        self.module = Path(directory.name) / 'module'
        self.source('main', 'Engine', 'public class Engine {}')
        for name in ('EngineTest', 'ContractTest'):
            self.source('test', name, f'class {name} {{}}')

    def source(self, kind, name, body):
        path = self.module / f'src/{kind}/java/demo/{name}.java'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f'package demo;\n{body}\n')

    def derive(self, text):
        (self.output / 'requirement-tests.json').write_text(
            text if isinstance(text, str) else json.dumps(text))

    def scope(self, associations=None, source='src/main/java/demo/Engine.java'):
        merged = pr_mutation.add_requirement_tests(associations or {}, self.output)
        return pr_mutation.test_scope(self.module, [source], merged)

    def test_without_the_file_nothing_is_derived(self):
        self.assertEqual(['demo.EngineTest*'], self.scope()[0])
        associations = {'demo.Engine': ('demo.ContractTest',)}
        self.assertEqual(associations,
                         pr_mutation.add_requirement_tests(associations, self.output))

    def test_a_derived_test_joins_the_named_ones(self):
        self.derive({'demo.Engine': ['demo.ContractTest']})
        self.assertEqual(['demo.ContractTest*', 'demo.EngineTest*'], self.scope()[0])

    def test_a_derived_test_joins_the_associated_ones(self):
        self.source('test', 'OtherTest', 'class OtherTest {}')
        self.derive({'demo.Engine': ['demo.ContractTest']})
        self.assertEqual(['demo.ContractTest*', 'demo.EngineTest*', 'demo.OtherTest*'],
                         self.scope({'demo.Engine': ('demo.OtherTest',)})[0])

    def test_an_association_of_another_class_is_kept(self):
        self.derive({'demo.Engine': ['demo.ContractTest']})
        merged = pr_mutation.add_requirement_tests({'demo.Other': ('demo.OtherTest',)}, self.output)
        self.assertEqual({'demo.Engine': ('demo.ContractTest',), 'demo.Other': ('demo.OtherTest',)},
                         merged)

    def test_a_derived_test_resolves_a_source_no_name_matches(self):
        self.source('main', 'Lonely', 'public class Lonely {}')
        for index in range(pr_mutation.PACKAGE_TEST_LIMIT):
            self.source('test', f'Filler{index}Test', f'class Filler{index}Test {{}}')
        lonely = 'src/main/java/demo/Lonely.java'
        self.assertEqual([lonely], self.scope(source=lonely)[1])
        self.derive({'demo.Lonely': ['demo.ContractTest']})
        self.assertEqual((['demo.ContractTest*'], []), self.scope(source=lonely)[:2])

    def test_derived_tests_count_toward_the_source_limit(self):
        names = [f'demo.Many{index}Test' for index in range(pr_mutation.SOURCE_TEST_LIMIT)]
        for name in names:
            self.source('test', name.rpartition('.')[2], f"class {name.rpartition('.')[2]} {{}}")
        self.derive({'demo.Engine': names})
        self.assertEqual(['src/main/java/demo/Engine.java'], self.scope()[1])

    def test_a_malformed_file_fails_the_run(self):
        for value in ('{', '[]', {'demo.Engine': 'demo.ContractTest'}, {'demo.Engine': 'ContractTest'},
                      {'demo.Engine': []},
                      {'demo.Engine': [1]}, {'demo.*': ['demo.ContractTest']},
                      {'demo.Engine': ['demo.*']}):
            with self.subTest(value=value):
                self.derive(value)
                with self.assertRaisesRegex(ValueError, 'requirement-tests.json'):
                    self.scope()

    def test_the_run_uses_the_derived_tests(self):
        self.derive({'demo.Engine': ['demo.ContractTest']})
        (self.output / 'selection.json').write_text(json.dumps(
            {'modules': {}, 'changed_lines': {}, 'dispositions_base': None}))
        seen = []
        original = pr_mutation.analyze_modules

        def analyze(root, output, selected, changed, seconds, associations, *rest, **options):
            seen.append(associations)
            return original(root, output, selected, changed, seconds, associations, *rest, **options)

        pr_mutation.analyze_modules = analyze
        self.addCleanup(setattr, pr_mutation, 'analyze_modules', original)
        root = self.output.parent / 'root'
        root.mkdir()
        pr_mutation.run(root, self.output, 1, False)
        self.assertEqual([{'demo.Engine': ('demo.ContractTest',)}], seen)


QUERY = 'bundles/sirix-query/'
MAIN = 'src/main/java/a/'
FOO, NOTE = MAIN + 'Foo.java', MAIN + 'Note.java'
VIEW = 'bundles/sirix-gui/src/main/java/org/sirix/gui/View.java'
# One requirement test per changed class, each a class of the built module's own test tree, so
# that every one of them could be selected and only the rule decides which is.
DERIVED = {'a.Foo': ['a.CodeRuleTest'], 'a.Note': ['a.CommentRuleTest'],
           'org.sirix.gui.View': ['a.UnbuiltRuleTest']}


# @Verifies("CONV-406")
class ExcludedSourceTest(unittest.TestCase):
    """A changed main source CONV-205 keeps out of the mutation derives no test either."""

    SETTINGS = ("rootProject.name = 'fixture'\n"
                "include(':sirix-query')\n"
                "project(':sirix-query').projectDir = file('bundles/sirix-query')\n")
    BASE = {QUERY + FOO: 'package a;\nclass Foo { int x = 1; }\n',
            QUERY + NOTE: 'package a;\nclass Note { int y = 1; } // old\n',
            VIEW: 'package org.sirix.gui;\nclass View { int z = 1; }\n'}
    # Code in the built source, a comment in the second, code in the one outside the build.
    EDIT = {QUERY + FOO: 'package a;\nclass Foo { int x = 2; }\n',
            QUERY + NOTE: 'package a;\nclass Note { int y = 1; } // new\n',
            VIEW: 'package org.sirix.gui;\nclass View { int z = 2; }\n'}

    def lane(self):
        """The real `select` and `run` over a history holding all three kinds of changed source."""
        with history() as repository:
            for name in ('Foo', 'Note'):  # the built bundle compiles both of its sources
                compiled = repository.root / QUERY / f'build/classes/java/main/a/{name}.class'
                compiled.parent.mkdir(parents=True, exist_ok=True)
                compiled.write_bytes(class_bytes(f'a/{name}', f'{name}.java'))
            repository.write({'.gitignore': 'build/\n'})
            base = repository.commit({
                'settings.gradle': self.SETTINGS, **self.BASE,
                **{f'{QUERY}src/test/java/a/{name}.java': f'package a;\nclass {name} {{}}\n'
                   for name in ('FooTest', 'CodeRuleTest', 'CommentRuleTest', 'UnbuiltRuleTest')}})
            repository.commit(self.EDIT)
            output = repository.root.parent / 'selected'
            output.mkdir()
            (output / 'requirement-tests.json').write_text(json.dumps(DERIVED))
            manifest = repository.select(base)
            return (manifest, *repository.run(base))

    def test_only_the_mutated_source_derives_its_requirement_test(self):
        manifest, code, commands, _, _ = self.lane()
        self.assertEqual((code, manifest['modules'], manifest['not_built']),
                         (0, {'sirix-query': [FOO]}, [VIEW]))
        # `a.FooTest` is the name-based match; `a.CodeRuleTest` is what the mutated source derives.
        # The comment-only and the not-built source derive nothing, so neither rule test is here.
        self.assertEqual(commands['sirix-query']['tests'], ['a.CodeRuleTest*', 'a.FooTest*'])


if __name__ == '__main__':
    unittest.main()
