"""Behaviour of `spec_trace.py`, derived from CONV-401 to CONV-406."""
import contextlib
import io
import json
import re
import subprocess
import sys
import unittest

import yaml

from trace_fixture import (ISSUE, REPOSITORY, RepositoryTestCase, java_test, requirement, spec_trace)

GRADLE_WORKFLOW = '.github/workflows/gradle.yml'
VERIFIED = '  @Test\n  @Verifies("FIX-101")\n  void holds() {}\n'


# @Verifies("CONV-104")
# @Verifies("CONV-402")
# @Verifies("CONV-403")
class AcceptanceTest(RepositoryTestCase):
    """The three gaps of the committed fixture repository, as report lines."""

    def setUp(self):
        super().setUp()
        self.use_fixture()

    def test_the_report_names_the_three_deliberate_gaps(self):
        status, out, _ = self.run_main('check')
        lines = out.splitlines()
        self.assertEqual(
            ['unmapped: FIX-102 (spec/FIX-fixture.md): MUST without a mapped test'],
            [line for line in lines if line.startswith('unmapped: ')])
        self.assertEqual(
            ['defect: bundles/demo/src/test/java/demo/DanglingTest.java:10: unknown-id: '
             '@Verifies("FIX-999") names a requirement that no chapter defines'],
            [line for line in lines if line.startswith('defect: ')])
        self.assertEqual(
            ['partial: FIX-103 (spec/FIX-fixture.md): demo.CrashTest: opt-in: '
             'weekly.yml / Crash recovery'],
            [line for line in lines if line.startswith('partial: ')])
        self.assertEqual(1, status)

    def test_the_whole_report_of_the_fixture(self):
        _, out, _ = self.run_main('check', '--output', str(self.output))
        headline = ('3 requirements: 1 with a test in a default lane, 1 partial, 1 unmapped MUSTs; '
                    '1 defects')
        self.assertEqual(headline, out.splitlines()[-1])
        report = (self.output / 'report.md').read_text()
        self.assertEqual(f"""# Specification traceability

{headline}.

Read from sources, never from test results: a test in a default lane is not proof that it passed (CONV-402).

## Defects

- `bundles/demo/src/test/java/demo/DanglingTest.java:10` unknown-id: @Verifies("FIX-999") names a requirement that no chapter defines

## Partial: no default lane runs a test of these

- FIX-103: demo.CrashTest: opt-in: weekly.yml / Crash recovery

## Unmapped MUSTs

- FIX-102 (A requirement no test verifies): MUST without a mapped test
""", report)
        self.assertEqual(report, (self.output / 'summary.md').read_text())

    def test_an_empty_section_says_so(self):
        self.chapter(requirement('FIX-101'), name='FIX-fixture.md')
        for name in ('DanglingTest', 'CrashTest'):
            (self.root / f'bundles/demo/src/test/java/demo/{name}.java').unlink()
        (self.root / 'README.md').unlink()  # it cites the requirements this test removes
        self.run_main('check', '--output', str(self.output))
        report = (self.output / 'report.md').read_text()
        self.assertEqual(3, report.count('\n\nNone.\n'))

    def test_an_opt_in_only_requirement_is_never_called_enforced(self):
        _, out, _ = self.run_main('check')
        self.assertNotIn('enforced', out)
        self.assertEqual('partial', self.coverage('FIX-103')[0])

    def test_the_check_passes_once_the_dangling_id_is_gone(self):
        (self.root / 'bundles/demo/src/test/java/demo/DanglingTest.java').unlink()
        status, out, _ = self.run_main('check')
        self.assertEqual(0, status)
        self.assertIn('unmapped: FIX-102', out)
        self.assertIn('partial: FIX-103', out)


# @Verifies("CONV-401")
class ReferenceTest(RepositoryTestCase):

    def references(self, text, **options):
        self.chapter(requirement('FIX-101'), requirement('FIX-102'))
        self.jvm_source(text, **options)
        report = self.analyze()
        return ({record['id']: [test['name'] for test in record['tests']]
                 for record in report['requirements'] if record['tests']},
                [defect['rule'] for defect in report['defects']])

    def test_accepted_forms(self):
        for form in ('@Verifies("FIX-101")', '@Verifies(value = "FIX-101", kind = "crash")',
                     '@Verifies(kind="work-budget", value="FIX-101")', '@Verifies( "FIX-101" )',
                     '@Verifies(\n      value = "FIX-101")', '@io.sirix.spec.Verifies("FIX-101")',
                     '@Verifies(/* the bound */ "FIX-101")'):
            with self.subTest(form=form):
                self.assertEqual(
                    ({'FIX-101': ['demo.SampleTest#holds']}, []),
                    self.references(java_test(f'  @Test\n  {form}\n  void holds() {{}}')))

    def test_other_forms_are_malformed_not_skipped(self):
        for form in ('@Verifies', '@Verifies()', '@Verifies(ID)', '@Verifies("FIX-1")',
                     '@Verifies("fix-101")', '@Verifies("FIX-101, FIX-102")', '@Verifies("")',
                     '@Verifies("FIX-" + "101")', '@Verifies({"FIX-101", "FIX-102"})',
                     '@Verifies(value = "FIX-101", kind = "")', '@Verifies(kind = "test")',
                     '@Verifies(value = "FIX-101", kind = "Two Words")', '@Verifies("FIX-1010")',
                     '@Verifies(value = "FIX-101", value = "FIX-102")',
                     '@Verifies(value = "FIX-101", since = "1")'):
            with self.subTest(form=form):
                mapped, rules = self.references(
                    java_test(f'  @Test\n  {form}\n  void holds() {{}}'))
                self.assertEqual({}, mapped)
                self.assertEqual(['malformed-reference'], rules)

    def test_a_malformed_reference_says_what_is_wrong_and_where(self):
        path = self.jvm_source(java_test('  @Test\n  @Verifies(ID)\n  void holds() {}'))
        self.assertEqual([{'file': path, 'line': 7, 'rule': 'malformed-reference',
                           'message': '@Verifies must name one requirement ID as a string literal, '
                                      'and optionally a kind'}], self.analyze()['defects'])
        self.jvm_source(java_test('  @Test void a() {}\n  @Verifies("FIX-101")\n  int field;'))
        self.assertEqual([{'file': path, 'line': 7, 'rule': 'malformed-reference',
                           'message': '@Verifies belongs to no test type or test method'}],
                         self.analyze()['defects'])

    def test_repeated_annotations_map_each_requirement(self):
        mapped, rules = self.references(java_test(
            '  @Verifies("FIX-101")\n  @Verifies("FIX-102")\n  @Test\n  void holds() {}'))
        self.assertEqual({'FIX-101': ['demo.SampleTest#holds'],
                          'FIX-102': ['demo.SampleTest#holds']}, mapped)
        self.assertEqual([], rules)

    def test_comments_and_strings_are_not_references(self):
        mapped, rules = self.references(java_test(
            '  // @Verifies("FIX-999")\n'
            '  /* @Verifies("FIX-999") */\n'
            '  /** {@code @Verifies("FIX-999")} */\n'
            '  static final String A = "@Verifies(\\"FIX-999\\")";\n'
            '  static final char QUOTE = \'"\'; // @Verifies("FIX-999")\n'
            '  static final String B = """\n      "@Verifies("FIX-999")\n      """;\n'
            '  @Test\n  void holds() {}'))
        self.assertEqual(({}, []), (mapped, rules))

    def test_a_similarly_named_annotation_is_not_a_reference(self):
        self.assertEqual(({}, []), self.references(java_test(
            '  @Test\n  @VerifiesNothing("FIX-999")\n  void holds() {}')))

    def test_a_string_that_ends_in_a_backslash_ends_there(self):
        path = self.jvm_source(java_test('  static final String PATH = "C:\\\\"; // spec: FIX-998'))
        self.assertEqual([('unknown-id', path, 6)], self.defects())

    def test_a_java_string_has_no_templates(self):
        self.assertEqual(({'FIX-101': ['demo.SampleTest#holds']}, []), self.references(
            java_test('  static final String OPEN = "${";\n' + VERIFIED)))

    def test_annotations_on_one_line_without_a_space(self):
        self.assertEqual(({'FIX-101': ['demo.SampleTest#holds']}, []), self.references(
            java_test('  @Test@Tag("a")@Verifies("FIX-101")void holds() {}')))

    def test_a_reference_without_arguments_is_located(self):
        path = self.jvm_source(java_test('  @Test\n  @Verifies\n  void holds() {}'))
        self.assertEqual([('malformed-reference', path, 7)], self.defects())

    def test_a_java_record(self):
        self.assertEqual(({'FIX-101': ['demo.SampleTest#holds']}, []), self.references(
            java_test(VERIFIED).replace('final class SampleTest', 'record SampleTest()')))

    def test_code_directly_after_a_comment(self):
        for comment in ('/* why */', '/**/', '/* a **/'):
            with self.subTest(comment=comment):
                self.assertEqual(({'FIX-101': ['demo.SampleTest#holds']}, []), self.references(
                    java_test(f'  @Test\n  {comment}@Verifies("FIX-101")\n  void holds() {{}}')))

    def test_a_comment_is_not_closed_by_its_own_opening(self):
        self.assertEqual(({}, []), self.references(
            java_test('  /*/ @Verifies("FIX-999") */\n  @Test\n  void holds() {}')))

    def test_a_type_annotation_names_the_type(self):
        self.assertEqual(({'FIX-101': ['demo.SampleTest']}, []), self.references(
            java_test('  @Test void holds() {}', annotations='@Verifies("FIX-101")')))

    def test_nested_types_are_named_by_binary_name(self):
        mapped, _ = self.references(java_test(
            '  @Nested\n  @Verifies("FIX-101")\n  class Inner {\n    @Test void a() {}\n  }\n'
            '  @Nested\n  class Other {\n    @Test\n    @Verifies("FIX-102")\n'
            '    void b() {}\n  }'))
        self.assertEqual({'FIX-101': ['demo.SampleTest$Inner'],
                          'FIX-102': ['demo.SampleTest$Other#b']}, mapped)

    def test_a_method_after_other_annotations_and_modifiers(self):
        mapped, _ = self.references(java_test(
            '  @Verifies("FIX-101")\n  @ParameterizedTest(name = "{0} (class)")\n'
            '  @ValueSource(strings = {"a", "}"})\n'
            '  public final <T extends Comparable<T>> void holds(final String value) {}'))
        self.assertEqual({'FIX-101': ['demo.SampleTest#holds']}, mapped)

    def test_kotlin(self):
        mapped, rules = self.references(
            'package demo\n\n@Verifies("FIX-101")\nclass SampleTest {\n'
            '  @Test\n  @Verifies("FIX-102")\n  fun `holds when (empty)`() = runTest {\n'
            '    val text = "${"class X {"}"\n  }\n}\n', language='kotlin')
        self.assertEqual({'FIX-101': ['demo.SampleTest'],
                          'FIX-102': ['demo.SampleTest#holds when (empty)']}, mapped)
        self.assertEqual([], rules)

    def test_a_kotlin_file_annotation_above_the_package(self):
        mapped, _ = self.references(
            '@file:JvmName("Samples")\npackage demo\nclass SampleTest {\n  @Test\n'
            '  @Verifies("FIX-101")\n  fun holds() {}\n}\n', language='kotlin')
        self.assertEqual({'FIX-101': ['demo.SampleTest#holds']}, mapped)

    def test_a_kotlin_function_with_an_expression_body(self):
        mapped, _ = self.references('package demo\nclass SampleTest {\n  @Test\n  @Verifies("FIX-101")\n'
                                    '  fun holds() = check(true)\n}\n', language='kotlin')
        self.assertEqual({'FIX-101': ['demo.SampleTest#holds']}, mapped)

    def test_kotlin_string_templates_hide_their_code(self):
        for template in ('"${"${"}"}"}"', '"${ if (a) { "}" } else { "{" } }"',
                         '"${map["{"]}"', '"""${"{"}"""',
                         '"""raw \\"""', '"$name {"', '"\\${"', '"${/* } */ a}"', "'{'"):
            with self.subTest(template=template):
                mapped, rules = self.references(
                    'package demo\nclass SampleTest {\n  @Test\n  fun first() {\n'
                    f'    val text = {template}\n  }}\n  @Test\n  @Verifies("FIX-101")\n'
                    '  fun second() {}\n}\nclass Other {\n  @Test\n  @Verifies("FIX-102")\n'
                    '  fun third() {}\n}\n', language='kotlin')
                self.assertEqual({'FIX-101': ['demo.SampleTest#second'],
                                  'FIX-102': ['demo.Other#third']}, mapped)
                self.assertEqual([], rules)

    def test_kotlin_type_headers(self):
        for header in ('class SampleTest', 'class SampleTest(val a: Map<String, Int>)',
                       'class SampleTest :\n    Base()', 'class SampleTest : // why\n    Base()',
                       'class SampleTest\n    : Base()',
                       'class SampleTest(\n    val a: Int,\n)', 'class SampleTest\n',
                       'class SampleTest<T> : Base<T>() where T : Any', 'object SampleTest',
                       'class SampleTest<T> : Base<T>()\n    where T : Any',
                       'internal class `SampleTest`'):
            with self.subTest(header=header):
                mapped, rules = self.references(
                    f'package demo\n{header} {{\n  @Test\n  @Verifies("FIX-101")\n'
                    '  fun holds() {}\n}\n', language='kotlin')
                self.assertEqual(({'FIX-101': ['demo.SampleTest#holds']}, []), (mapped, rules))

    def test_a_kotlin_type_without_a_body_owns_nothing(self):
        mapped, _ = self.references(
            'package demo\nclass Marker(val a: Int)\nclass Empty\n\nclass SampleTest {\n'
            '  @Test\n  @Verifies("FIX-101")\n  fun holds() {}\n}\n', language='kotlin')
        self.assertEqual({'FIX-101': ['demo.SampleTest#holds']}, mapped)

    def test_a_type_of_the_default_package(self):
        mapped, _ = self.references(
            'final class SampleTest {\n  @Test\n  @Verifies("FIX-101")\n  void holds() {}\n}\n')
        self.assertEqual({'FIX-101': ['SampleTest#holds']}, mapped)
        mapped, _ = self.references(
            '@Verifies("FIX-101")\nfinal class SampleTest {\n  @Test\n  void holds() {}\n}\n')
        self.assertEqual({'FIX-101': ['SampleTest']}, mapped)

    def test_an_abstract_method_can_carry_a_reference(self):
        mapped, _ = self.references(
            'package demo;\nabstract class SampleTest {\n  @Test\n  @Verifies("FIX-101")\n'
            '  abstract void holds();\n}\n')
        self.assertEqual({'FIX-101': ['demo.SampleTest#holds']}, mapped)

    def test_the_kind_is_reported(self):
        self.jvm_source(java_test('  @Test\n  @Verifies(value = "FIX-101", kind = "crash")\n'
                                  '  void a() {}\n  @Test\n  @Verifies("FIX-101")\n  void b() {}'))
        record, = self.analyze()['requirements']
        self.assertEqual(['crash', 'test'], [test['kind'] for test in record['tests']])

    def test_an_annotation_on_neither_type_nor_method_is_malformed(self):
        self.assertEqual(({}, ['malformed-reference']), self.references(java_test(
            '  @Verifies("FIX-101")\n  private int field = compute();\n  @Test void holds() {}')))

    def test_a_method_that_is_no_test_carries_no_reference(self):
        self.assertEqual(({}, ['malformed-reference']), self.references(java_test(
            '  @Test void holds() {}\n  @Verifies("FIX-101")\n  void helper() {}')))

    def test_a_type_without_a_test_carries_no_reference(self):
        self.assertEqual(({}, ['malformed-reference']), self.references(
            java_test('  void helper() {}', annotations='@Verifies("FIX-101")')))

    def test_a_reference_without_a_test_says_so_and_supports_no_claim(self):
        self.chapter(requirement('FIX-101', Status='enforced'))
        path = self.jvm_source(java_test('  void helper() {}', annotations='@Verifies("FIX-101")'))
        report = self.analyze()
        self.assertEqual(
            [{'file': path, 'line': 4, 'rule': 'malformed-reference',
              'message': '@Verifies belongs to no test type or test method'},
             {'file': 'spec/FIX-fixture.md', 'line': 5, 'rule': 'unsupported-claim',
              'message': 'FIX-101 claims enforced, and no test in a default lane verifies it'}],
            report['defects'])
        self.assertEqual('unmapped', report['requirements'][0]['coverage'])

    def test_a_test_behind_an_annotation_of_the_repository_carries_a_reference(self):
        self.write('bundles/demo/src/test/java/demo/SirixTest.java',
                   'package demo;\n@Test\n@interface SirixTest {}\n')
        self.assertEqual(({'FIX-101': ['demo.SampleTest#holds']}, []), self.references(java_test(
            '  @SirixTest\n  @Verifies("FIX-101")\n  void holds() {}')))
        self.assertEqual(({'FIX-101': ['demo.SampleTest']}, []), self.references(
            java_test('  @SirixTest void holds() {}', annotations='@Verifies("FIX-101")')))

    def test_a_cycle_of_annotations_ends_and_still_finds_the_test(self):
        self.write('bundles/demo/src/test/java/demo/One.java',
                   'package demo;\n@Two @Documented\n@interface One {}\n')
        self.write('bundles/demo/src/test/java/demo/Two.java',
                   'package demo;\n@One @Test\n@interface Two {}\n')
        self.assertEqual(({'FIX-101': ['demo.SampleTest#holds']}, []), self.references(java_test(
            '  @One\n  @Verifies("FIX-101")\n  void holds() {}')))

    def test_a_type_that_only_nests_or_inherits_tests_carries_a_reference(self):
        self.assertEqual(({'FIX-101': ['demo.SampleTest']}, []), self.references(java_test(
            '  @Nested class Inner {\n    @Test void a() {}\n  }',
            annotations='@Verifies("FIX-101")')))
        self.write('bundles/demo/src/test/java/demo/Base.java',
                   'package demo;\nabstract class Base { @Test void a() {} }\n')
        self.assertEqual(({'FIX-101': ['demo.SampleTest']}, []), self.references(
            java_test('', annotations='@Verifies("FIX-101")').replace(
                'SampleTest {', 'SampleTest extends Base {')))

    def test_a_nested_type_covers_the_supertypes_of_its_own_type_only(self):
        self.write('bundles/demo/src/test/java/demo/Base.java',
                   'package demo;\nabstract class Base { @Test void inherited() {} }\n')
        outer = ('package demo;\nfinal class SampleTest extends Base {\n'
                 '  @Verifies("FIX-101")\n  @Nested class Inner%s {%s}\n}\n')
        path = self.jvm_source(outer % ('', '\n    @Test @Disabled void own() {}\n  '))
        coverage, tests = self.coverage()
        self.assertEqual(('partial', [('demo.SampleTest$Inner', 'not-run')]),
                         (coverage, [(name, lane) for name, lane, _ in tests]))
        self.jvm_source(outer % ('', ''))
        self.assertEqual(('unmapped', []), self.coverage())
        self.assertEqual([('malformed-reference', path, 3)], self.defects())
        self.jvm_source(outer % (' extends Base', ''))
        coverage, tests = self.coverage()
        self.assertEqual(('default-lane', [('demo.SampleTest$Inner', 'default-lane')]),
                         (coverage, [(name, lane) for name, lane, _ in tests]))

    def test_a_kotlin_top_level_function_carries_no_test(self):
        path = self.write('bundles/demo/src/test/kotlin/demo/LooseTest.kt',
                          'package demo\n\n@Test\n@Verifies("FIX-101")\nfun holds() {}\n')
        self.assertEqual([{'file': path, 'line': 4, 'rule': 'malformed-reference',
                           'message': '@Verifies belongs to no test type or test method'}],
                         self.analyze()['defects'])
        self.assertEqual(('unmapped', []), self.coverage())

    def test_a_type_of_the_tools_fixtures_is_no_supertype_and_no_annotation(self):
        fixtures = 'spec/tools/tests/fixtures/repository/bundles/demo/src/test/java/demo'
        self.write(f'{fixtures}/Base.java',
                   'package demo;\nabstract class Base { @Test void a() {} }\n')
        self.write(f'{fixtures}/SirixTest.java',
                   'package demo;\n@Test\n@interface SirixTest {}\n')
        self.assertEqual(({}, ['malformed-reference']), self.references(
            java_test('', annotations='@Verifies("FIX-101")').replace(
                'SampleTest {', 'SampleTest extends Base {')))
        self.assertEqual(({}, ['malformed-reference']), self.references(
            java_test('  @SirixTest void holds() {}', annotations='@Verifies("FIX-101")')))

    def test_python_marker(self):
        self.write('.github/workflows/python.yml', """
on: {pull_request: }
jobs:
  python:
    runs-on: ubuntu-latest
    steps:
      - run: python3 -m unittest discover -s tests -p 'test_*.py'
""")
        self.chapter(requirement('FIX-101'), requirement('FIX-102'), requirement('FIX-103'))
        self.write('tests/test_demo.py', '''
TEXT = """
# @Verifies("FIX-999")
class NotAClass:
"""

# @Verifies("FIX-101")
# @Verifies("FIX-102")
class DemoTest(unittest.TestCase):
    # @Verifies("FIX-103")
    # Why this one is separate.
    @patch("x")
    def test_a(self):
        value = 1  # @Verifies("FIX-999") mentions the form, away from a definition
''')
        report = self.analyze()
        self.assertEqual(
            {'FIX-101': ['tests/test_demo.py::DemoTest'],
             'FIX-102': ['tests/test_demo.py::DemoTest'],
             'FIX-103': ['tests/test_demo.py::DemoTest.test_a']},
            {record['id']: [test['name'] for test in record['tests']]
             for record in report['requirements']})
        self.assertEqual([], report['defects'])

    def test_python_marker_above_no_test_is_malformed(self):
        self.write('tests/test_demo.py', '# @Verifies("FIX-101")\nVALUE = 1\n')
        self.assertEqual([('malformed-reference', 'tests/test_demo.py', 1)], self.defects())

    def test_a_python_class_without_a_test_carries_no_reference(self):
        for body in ('    def build(self): pass\n', '    pass\n'):
            with self.subTest(body=body):
                self.write('tests/test_demo.py', f'# @Verifies("FIX-101")\nclass Helper(Base):\n{body}')
                report = self.analyze()
                self.assertEqual([('malformed-reference', 'tests/test_demo.py', 1)],
                                 [(defect['rule'], defect['file'], defect['line'])
                                  for defect in report['defects']])
                self.assertEqual('unmapped', report['requirements'][0]['coverage'])

    def test_a_python_helper_beside_a_test_carries_no_reference(self):
        self.write('tests/test_demo.py', '# @Verifies("FIX-101")\nclass Helper:\n'
                   '    def build(self): pass\n\n\nclass Demo:\n    def test_it(self): pass\n')
        report = self.analyze()
        self.assertEqual([('malformed-reference', 'tests/test_demo.py', 1)],
                         [(defect['rule'], defect['file'], defect['line'])
                          for defect in report['defects']])
        self.assertEqual('unmapped', report['requirements'][0]['coverage'])

    def test_a_python_class_that_nests_a_test_carries_a_reference(self):
        self.write('tests/test_demo.py', '# @Verifies("FIX-101")\nclass DemoTest:\n'
                   '    class Inner:\n        def test_a(self): pass\n')
        report = self.analyze()
        self.assertEqual(['tests/test_demo.py::DemoTest'],
                         [test['name'] for test in report['requirements'][0]['tests']])
        self.assertEqual([], report['defects'])

    def test_nested_python_tests(self):
        self.chapter(requirement('FIX-101'), requirement('FIX-102'))
        self.write('tests/test_demo.py', 'if True:\n    class OuterTest:\n        class InnerTest:\n'
                   '            # @Verifies("FIX-101")\n            async def test_a(self): pass\n'
                   '            # @Verifies("FIX-102")\n            def helper(self): pass\n')
        report = self.analyze()
        self.assertEqual(['tests/test_demo.py::OuterTest.InnerTest.test_a'],
                         [test['name'] for test in report['requirements'][0]['tests']])
        self.assertEqual([('malformed-reference', 'tests/test_demo.py', 6)],
                         [(defect['rule'], defect['file'], defect['line'])
                          for defect in report['defects']])

    def test_python_decorators_with_and_without_a_call(self):
        self.write('tests/test_demo.py', 'class DemoTest:\n    @staticmethod\n    def helper(): pass\n\n'
                   '    # @Verifies("FIX-101")\n    @patch("a")\n    @unittest.expectedFailure\n'
                   '    def test_a(self): pass\n')
        self.assertEqual('tests/test_demo.py::DemoTest.test_a', self.coverage()[1][0][0])

    def test_the_tools_own_fixtures_are_no_references(self):
        for path in ('spec/tools/tests/fixtures/a/A.java', 'spec/tools/tests/fixtures/a/GUIDE.md'):
            self.write(path, '// spec: FIX-998\n')
        self.assertEqual([], self.defects())
        source = self.write('spec/tools/z.py', '# spec: FIX-998\n')
        document = self.write('spec/z.md', 'FIX-997\n')
        self.assertEqual({('unknown-id', source, 1), ('dangling-citation', document, 1)},
                         set(self.defects()))

    def test_a_python_test_that_a_condition_defines(self):
        self.write('tests/test_demo.py', 'class DemoTest:\n    if True:\n'
                   '        # @Verifies("FIX-101")\n        def test_a(self): pass\n')
        self.assertEqual('tests/test_demo.py::DemoTest.test_a', self.coverage()[1][0][0])

    def test_malformed_python_marker(self):
        self.write('tests/test_demo.py',
                   '# @Verifies(FIX-101)\nclass DemoTest:\n    def test_a(self): pass\n')
        self.assertEqual([('malformed-reference', 'tests/test_demo.py', 1)], self.defects())

    def test_code_tags(self):
        for text in ('// spec: FIX-101', '/** {@code spec: FIX-101} explains it. */',
                     '/*\n * spec: FIX-101\n */', 'int a = 1; // why (#12). spec: FIX-102, FIX-101'):
            with self.subTest(text=text):
                path = self.write('bundles/demo/src/main/java/demo/Demo.java',
                                  f'package demo;\n{text}\nclass Demo {{}}\n')
                self.chapter(requirement('FIX-101'), requirement('FIX-102'))
                base = self.commit()
                (self.root / path).write_text((self.root / path).read_text() + '// edited\n')
                touched = [entry['id'] for entry in self.analyze(base=base)['touched']]
                self.assertIn('FIX-101', touched)
                self.assertEqual('FIX-102' in text, 'FIX-102' in touched)
                self.assertEqual([], self.defects())

    def test_a_malformed_code_tag(self):
        path = self.write('bundles/demo/src/main/java/demo/Demo.java',
                          'package demo;\n\n/*\n * Why.\n * spec: FIX-1, FIX-101\n */\nclass Demo {}\n')
        self.assertEqual([{'file': path, 'line': 5, 'rule': 'malformed-reference',
                           'message': 'spec: FIX-1 is not a requirement ID'}],
                         self.analyze()['defects'])

    def test_a_code_tag_inside_a_long_comment_is_found_on_its_line(self):
        path = self.write('bundles/demo/src/main/java/demo/Demo.java',
                          'package demo;\n/*\n\n * Why.\n * spec: FIX-998\n\n */\nclass Demo {}\n')
        self.assertEqual([('unknown-id', path, 5)], self.defects())

    def test_words_that_only_look_like_a_tag(self):
        self.write('bundles/demo/src/main/java/demo/Demo.java',
                   'package demo;\n// spec: the day window. See subspec: FIX-998, spec FIX-998.\n')
        self.assertEqual([], self.defects())

    def test_a_code_tag_on_a_last_line_without_a_line_end(self):
        path = self.write('bundles/demo/src/main/java/demo/Demo.java', 'class Demo {} // spec: FIX-998')
        self.assertEqual([('unknown-id', path, 1)], self.defects())

    def test_a_code_tag_below_leading_blank_lines(self):
        path = self.write('bundles/demo/src/main/java/demo/Demo.java',
                          '\n\n// spec: FIX-998\nclass Demo {}\n')
        self.assertEqual([('unknown-id', path, 3)], self.defects())

    def test_a_dangling_code_tag_is_a_defect(self):
        path = self.write('bundles/demo/src/main/java/demo/Demo.java',
                          'package demo;\n\n// spec: FIX-101, FIX-998\nclass Demo {}\n')
        self.assertEqual([('unknown-id', path, 3)], self.defects())

    def test_a_code_tag_in_a_string_is_not_a_reference(self):
        self.write('bundles/demo/src/main/java/demo/Demo.java',
                   'package demo;\nclass Demo { String text = "spec: FIX-998"; }\n')
        self.assertEqual([], self.defects())

    def test_a_python_code_tag(self):
        path = self.write('tools/demo.py', 'TEXT = "spec: FIX-997"\n\nX = 1  # spec: FIX-998\n')
        self.assertEqual([('unknown-id', path, 3)], self.defects())


# @Verifies("CONV-101")
# @Verifies("CONV-402")
class ChapterTest(RepositoryTestCase):

    def test_every_unmapped_must_of_every_chapter_is_named(self):
        names = [f'FIX-{number}' for number in range(101, 131)]
        self.chapter(*(requirement(name) for name in names))
        self.chapter(requirement('TWO-101'), requirement('TWO-102'), name='TWO-second.md')
        _, out, _ = self.run_main('check')
        self.assertEqual(sorted(names) + ['TWO-101', 'TWO-102'],
                         re.findall(r'^unmapped: (\S+) ', out, flags=re.M))

    def test_a_should_without_a_test_is_not_an_unmapped_must(self):
        self.chapter(requirement('FIX-101', Level='SHOULD'))
        _, out, _ = self.run_main('check')
        self.assertNotIn('unmapped: ', out)

    def test_fields_on_one_line_and_headings_of_either_depth(self):
        self.write('spec/FIX-fixture.md',
                   '# FIX — Chapter\n\n#### FIX-101 — Nested heading\n\n'
                   '- **Level:** MUST · **Status:** proposed · **Since:** 1.0\n'
                   '- **Code:** none\n- **Verified by:** one · two,\n  on a second line\n'
                   '- **Evidence class:** doc-only\n- **Gap/note:** —\n\nIt MUST hold.\n')
        self.assertEqual([], self.defects())
        record, = self.analyze()['requirements']
        self.assertEqual(('MUST', 'proposed'), (record['level'], record['status']))

    def test_a_missing_field_is_a_defect(self):
        for field in ('Level', 'Status', 'Since', 'Code', 'Verified by', 'Evidence class',
                      'Gap/note'):
            with self.subTest(field=field):
                self.chapter(requirement('FIX-101', without=(field,)))
                report = self.analyze()
                self.assertEqual([('missing-field', 'spec/FIX-fixture.md', 5)],
                                 [(defect['rule'], defect['file'], defect['line'])
                                  for defect in report['defects']])
                self.assertIn(field, report['defects'][0]['message'])

    def test_unknown_level_or_status(self):
        for field, value in (('Level', 'OUGHT'), ('Status', 'implemented')):
            with self.subTest(field=field):
                self.chapter(requirement('FIX-101', **{field: value}))
                self.assertEqual(['invalid-field'], self.rules())

    def test_every_listed_status_is_accepted(self):
        for status in ('partial', 'gap', 'designed (since 1.0)', 'proposed; later', 'open'):
            with self.subTest(status=status):
                self.chapter(requirement('FIX-101', Status=status))
                self.assertEqual([], self.defects())

    def test_malformed_headings(self):
        for heading in ('### FIX-1 — Short', '### FIX-1011 — Long', '### FIX-101 - Hyphen',
                        '### TWO-101 — Another chapter', '### FIX-101'):
            with self.subTest(heading=heading):
                self.chapter(requirement('FIX-102'), f'{heading}\n\ntext\n')
                self.assertEqual([('malformed-heading', 'spec/FIX-fixture.md', 17)], self.defects())

    def test_a_heading_that_only_mentions_ids_is_no_requirement(self):
        self.chapter(requirement('FIX-101'), '## Inventory (FIX-101)\n\n### Notes on FIX-101\n')
        self.assertEqual([], self.defects())

    def test_a_heading_in_a_code_block_is_no_requirement(self):
        self.chapter(requirement('FIX-101'), '```markdown\n### FIX-1 — Example\n```\n')
        self.assertEqual([], self.defects())

    def test_duplicate_ids(self):
        self.chapter(requirement('FIX-101'), requirement('FIX-101'))
        self.assertEqual([('duplicate-id', 'spec/FIX-fixture.md', 17)], self.defects())

    def test_a_requirement_below_another_ends_it(self):
        self.chapter(requirement('FIX-101', text='The outer text.'),
                     '#' + requirement('FIX-102', text='The inner text.'))
        self.assertEqual(['The outer text.', 'The inner text.'],
                         [record['text'] for record in self.analyze()['requirements']])

    def test_a_malformed_heading_does_not_hide_the_next_requirement(self):
        self.chapter('### FIX-1 — Short\n\ntext\n\n', requirement('FIX-102'))
        self.assertEqual(['malformed-heading'], self.rules())
        self.assertEqual('unmapped', self.coverage('FIX-102')[0])

    def test_a_chapter_with_malformed_headings_only_is_still_a_chapter(self):
        self.chapter('### TWO-1 — Short\n\ntext\n', name='TWO-second.md')
        self.assertEqual([('malformed-heading', 'spec/TWO-second.md', 5)], self.defects())

    def test_a_document_without_requirements_does_not_hide_the_next_chapter(self):
        self.write('spec/AAA-inventory.md', '# Inventory\n\n## Of what\n')
        self.assertEqual('unmapped', self.coverage()[0])
        self.assertEqual([], self.defects())

    def test_the_text_of_the_last_requirement_is_complete(self):
        self.write('spec/FIX-fixture.md', '# FIX — Chapter\n\n## Requirements\n\n'
                   + requirement('FIX-101', text='First line.\nLast line.').rstrip())
        self.assertEqual('First line.\nLast line.', self.analyze()['requirements'][0]['text'])

    def test_a_repository_that_retired_nothing(self):
        (self.root / 'spec/RETIRED.md').unlink()
        self.assertEqual('unmapped', self.coverage()[0])

    def test_a_defect_says_what_is_wrong(self):
        self.retire('FIX-201')
        self.jvm_source(java_test('  @Test\n  @Verifies("FIX-201")\n  void holds() {}'))
        self.chapter(requirement('FIX-101', Status='enforced'), requirement('FIX-101'),
                     requirement('FIX-201'), requirement('FIX-103', Level='WILL', Status='done'),
                     '### FIX-1 — Short\n\ntext\n\n',
                     tail='## Traceability\n\n| Requirement | Verification | Status |\n|---|---|---|\n'
                          '| FIX-103 | none | partial |\n| FIX-150 | none | gap |\n')
        messages = '\n'.join(defect['message'] for defect in self.analyze()['defects'])
        for part in ('FIX-101 is already in spec/FIX-fixture.md:5',
                     'FIX-201 is already in spec/RETIRED.md, as retired',
                     '@Verifies("FIX-201") names a retired requirement',
                     'has the unknown level "WILL"', 'has the unknown status "done"',
                     '"FIX-1 — Short" is not "FIX-NNN — <title>"',
                     'FIX-101 claims enforced, and no test in a default lane verifies it',
                     'FIX-103 is "partial" here and "done" in its requirement',
                     'FIX-150 is not defined in this chapter'):
            with self.subTest(part=part):
                self.assertIn(part, messages)

    def test_another_heading_of_the_same_depth_ends_a_requirement(self):
        self.chapter(requirement('FIX-101', text='The text.'), '### Notes\n\nNot part of it.\n')
        self.assertEqual('The text.', self.analyze()['requirements'][0]['text'])

    def test_a_retired_id_cannot_be_defined(self):
        self.retire('FIX-101')
        self.assertEqual([('duplicate-id', 'spec/FIX-fixture.md', 5)], self.defects())

    def test_a_retired_id_cannot_be_verified(self):
        self.retire('FIX-201')
        path = self.jvm_source(java_test('  @Test\n  @Verifies("FIX-201")\n  void holds() {}'))
        self.assertEqual([('retired-id', path, 7)], self.defects())

    def test_superseded_wording_keeps_its_id(self):
        self.write('spec/RETIRED.md', '# Retired\n\n## Superseded wording, IDs retained\n\n'
                                      '| ID | Subject |\n|---|---|\n| FIX-101 | subject |\n')
        self.assertEqual([], self.defects())

    def retire(self, name):
        self.write('spec/RETIRED.md', '# Retired\n\n## Retired before adoption\n\n'
                                      f'| ID | Subject |\n|---|---|\n| {name} | subject |\n')


# @Verifies("CONV-402")
class FindingTest(RepositoryTestCase):

    def test_links_to_absent_files_and_headings(self):
        self.write('docs/GUIDE.md', '# The guide\n\n## Set `up` & run\n\n## Twice\n\n## Twice\n')
        for target, rules in (('../docs/GUIDE.md', []), ('../docs', []),
                              ('../docs/GUIDE.md#the-guide', []), ('#fix-101--a-requirement', []),
                              ('../docs/GUIDE.md#set-up--run', []), ('../docs/GUIDE.md#twice-1', []),
                              ('https://example.invalid/none', []),
                              ('HTTPS://example.invalid/none', []),
                              ('../docs/GONE.md', ['dangling-link']), ('#gone', ['dangling-link']),
                              ('../docs/GUIDE.md#gone', ['dangling-link']),
                              ('../docs/GUIDE.md#twice-2', ['dangling-link'])):
            with self.subTest(target=target):
                self.chapter(requirement('FIX-101', Code=f'[code]({target})'))
                self.assertEqual(rules, self.rules())

    def test_anchors_of_unusual_headings(self):
        self.write('docs/GUIDE.md', '# A [link](x.md) in *it*\n\n<a id="explicit"></a>\n\n'
                                    '<a name="named"></a>\n\n## Same\n\n## Same\n\n## Same\n')
        for fragment, rules in (('a-link-in-it', []), ('explicit', []), ('named', []),
                                ('same', []), ('same-1', []), ('same-2', []),
                                ('same-3', ['dangling-link'])):
            with self.subTest(fragment=fragment):
                self.chapter(requirement('FIX-101', Code=f'[x](../docs/GUIDE.md#{fragment})'))
                self.assertEqual(rules, self.rules())

    def test_a_dangling_link_is_located(self):
        self.chapter(requirement('FIX-101', text='See\n[it](gone.md).'))
        self.assertEqual([{'file': 'spec/FIX-fixture.md', 'line': 16, 'rule': 'dangling-link',
                           'message': 'gone.md links a file that does not exist'}],
                         self.analyze()['defects'])

    def test_only_the_specifications_own_links_are_checked(self):
        self.write('docs/GUIDE.md', '[it](gone.md)\n')
        self.assertEqual([], self.defects())

    def test_a_document_of_the_tool_is_checked_outside_its_fixtures(self):
        self.write('spec/tools/tests/fixtures/a/GUIDE.md', '# Guide\n\n[it](gone.md)\n')
        self.assertEqual([], self.defects())
        path = self.write('spec/tools/tests/NOTES.md', '# Notes\n\n[it](gone.md)\n')
        self.assertEqual([('dangling-link', path, 3)], self.defects())

    def test_a_link_in_a_code_block_is_an_example(self):
        self.chapter(requirement('FIX-101'), '```\n[x](gone.md)\n```\n\nUse `[x](gone.md)`.\n')
        self.assertEqual([], self.defects())

    def test_a_document_cites_an_undefined_id(self):
        path = self.write('docs/GUIDE.md', '# Guide\n\nSee FIX-101 and FIX-404.\n')
        self.assertEqual([('dangling-citation', path, 3)], self.defects())

    def test_a_document_may_cite_a_retired_id_and_other_series(self):
        self.write('spec/RETIRED.md', '## Retired\n\n| ID | S |\n|---|---|\n| FIX-201 | s |\n')
        self.write('docs/GUIDE.md', 'FIX-201, PTG-101, SHA-256, AFIX-404, FIX-4041, FIX-101–103\n')
        self.assertEqual([], self.defects())

    def test_traceability_rows(self):
        table = '## Traceability\n\n| Requirement | Verification | Status |\n|---|---|---|\n'
        for row, rules in (('| FIX-101 | none | partial |', []),
                           ('| FIX-101 | a, b | partial, see the note |', []),
                           ('| FIX-101 | See requirement | See requirement |', []),
                           ('| FIX-101 | none | [See requirement](#fix-101--a-requirement) |', []),
                           ('| FIX-101 | none | enforced |', ['stale-mapping']),
                           ('| FIX-150 | none | partial |', ['dangling-citation', 'stale-mapping'])):
            with self.subTest(row=row):
                self.chapter(requirement('FIX-101'), tail=table + row + '\n')
                self.assertEqual(rules, self.rules())

    def test_a_stale_row_is_located(self):
        table = '## Traceability\n\n| Requirement | Verification | Status |\n|---|---|---|\n'
        self.chapter(requirement('FIX-101'), tail=table + '| FIX-101 | none | enforced |\n')
        self.assertEqual([('stale-mapping', 'spec/FIX-fixture.md', 21)], self.defects())
        self.chapter(requirement('FIX-101'), tail=table.replace('\n\n|', '\n\n### Part one\n\n|')
                     + '| FIX-101 | none | enforced |\n')
        self.assertEqual([('stale-mapping', 'spec/FIX-fixture.md', 23)], self.defects())

    def test_enforced_needs_a_test_in_a_default_lane(self):
        self.chapter(requirement('FIX-101', Status='enforced'))
        self.assertEqual([('unsupported-claim', 'spec/FIX-fixture.md', 5)], self.defects())
        self.jvm_source(java_test(VERIFIED))
        self.assertEqual([], self.defects())
        self.jvm_source(java_test('  @Disabled\n' + VERIFIED))
        self.assertEqual([('unsupported-claim', 'spec/FIX-fixture.md', 5)], self.defects())

    def test_a_defect_is_annotated_on_its_file(self):
        self.write('docs/GUIDE.md', 'FIX-404\n')
        _, out, _ = self.run_main('check', '--annotate')
        self.assertIn('::error file=docs/GUIDE.md,line=1::dangling-citation: ', out)

    def test_annotations_do_not_replace_the_report(self):
        self.write('docs/GUIDE.md', 'FIX-404\n')
        plain, annotated = (self.run_main('check', *options)[1].splitlines()
                            for options in ((), ('--annotate',)))
        self.assertEqual(plain, [line for line in annotated if not line.startswith('::')])

    def test_an_annotation_cannot_be_broken_by_a_file_name(self):
        self.write('docs/A,b:c\r\nd%.md', 'FIX-404\n')
        _, out, _ = self.run_main('check', '--annotate')
        self.assertIn('::error file=docs/A%2Cb%3Ac%0D%0Ad%25.md,line=1::', out)

    def test_a_message_keeps_its_line(self):
        self.write('spec/waivers.yml',
                   'schema: 1\nbacklog: open\nwaivers:\n  - {id: "100%\\r\\nx", issue: "y"}\n')
        _, out, _ = self.run_main('check', '--annotate')
        self.assertIn('invalid-waiver: 100%25%0D%0Ax must link', out)


# @Verifies("CONV-402")
class TouchedTest(RepositoryTestCase):

    def setUp(self):
        super().setUp()
        self.source = self.write('bundles/demo/src/main/java/demo/Demo.java', 'class Demo {}\n')
        self.other = self.write('bundles/demo/src/main/java/demo/Other.java', 'class Other {}\n')
        self.chapter(
            requirement('FIX-101', Code=f'[Demo.java](../{self.source}) `answer`',
                        text='The first text MUST be shown.\n\nIts second paragraph too.'),
            requirement('FIX-102', Code=f'[Other.java](../{self.other})'),
            requirement('FIX-103', Code='[the module](../bundles/demo/src/main)'))
        self.base = self.commit()

    def touched(self):
        return {entry['id']: entry['reasons'] for entry in self.analyze(base=self.base)['touched']}

    def test_nothing_changed(self):
        self.assertEqual({}, self.touched())

    def test_a_changed_file_lists_the_requirements_that_link_it(self):
        self.write(self.source, 'class Demo { int a; }\n')
        self.assertEqual({'FIX-101', 'FIX-103'}, set(self.touched()))
        self.assertIn(self.source, self.touched()['FIX-101'][0])

    def test_every_reason_is_given_once(self):
        self.jvm_source(java_test(VERIFIED + VERIFIED.replace('holds', 'other')))
        self.write(self.source, '// spec: FIX-102\nclass Demo { int a; }\n')
        test = 'bundles/demo/src/test/java/demo/SampleTest.java'
        self.assertEqual(
            {'FIX-101': [f'{self.source} changed; its Code field links {self.source}',
                         f'{test} changed; demo.SampleTest#holds verifies it',
                         f'{test} changed; demo.SampleTest#other verifies it'],
             'FIX-102': [f'{self.source} changed; {self.source} names it'],
             'FIX-103': [f'{self.source} changed; its Code field links bundles/demo/src/main']},
            self.touched())
        _, out, _ = self.run_main('check', '--base-sha', self.base)
        self.assertIn(f'touched: FIX-102: {self.source} changed; {self.source} names it', out)
        self.assertIn(f'links {self.source}; {test} changed;', out)

    def test_a_link_to_a_heading_of_a_file_belongs_to_the_file(self):
        guide = self.write('docs/GUIDE.md', '# Guide\n')
        self.chapter(requirement('FIX-101', Code=f'[guide](../{guide}#guide), [web](https://x.invalid)'))
        self.base = self.commit()
        self.write(guide, '# Guide\n\nedited\n')
        self.assertEqual({'FIX-101'}, set(self.touched()))

    def test_a_deleted_or_renamed_file_still_lists_them(self):
        (self.root / self.source).rename(self.root / 'bundles/demo/src/main/java/demo/New.java')
        self.git('add', '-A')
        self.assertIn('FIX-101', self.touched())

    def test_a_changed_test_lists_the_requirement_it_verifies(self):
        self.jvm_source(java_test(VERIFIED.replace('101', '102')))
        self.git('add', '-A')
        self.assertEqual({'FIX-102'}, set(self.touched()))

    def test_an_edited_requirement_is_listed(self):
        path = self.root / 'spec/FIX-fixture.md'
        path.write_text(path.read_text().replace('second paragraph', 'last paragraph'))
        self.assertEqual({'FIX-101'}, set(self.touched()))

    def test_changes_the_base_branch_made_since_are_not_the_pull_requests(self):
        self.git('checkout', '-q', '-b', 'topic')
        self.write(self.other, 'class Other { int a; }\n')
        self.commit()
        self.git('checkout', '-q', 'main')
        self.write(self.source, 'class Demo { int a; }\n')
        self.base = self.commit()
        self.git('checkout', '-q', 'topic')
        self.assertEqual({'FIX-102', 'FIX-103'}, set(self.touched()))

    def test_the_report_holds_the_full_text(self):
        self.write(self.source, 'class Demo { int a; }\n')
        self.run_main('check', '--base-sha', self.base, '--output', str(self.output))
        for name in ('report.md', 'summary.md'):
            text = (self.output / name).read_text()
            self.assertIn('The first text MUST be shown.\n\nIts second paragraph too.', text)
            self.assertNotIn('FIX-102 — ', text)
            self.assertIn('## Unmapped MUSTs\n\n- FIX-101 ', text)
            self.assertEqual(text.count('<details>'), text.count('</details>'))

    def test_a_summary_that_is_too_long_says_what_it_leaves_out(self):
        names = [f'FIX-{number}' for number in range(201, 221)]
        self.chapter(*(requirement(name, Code=f'[Demo.java](../{self.source})',
                                   text='It MUST be long. ' + 'x' * 60_000) for name in names))
        self.run_main('check', '--base-sha', self.base, '--output', str(self.output))
        report = (self.output / 'report.md').read_text()
        summary = (self.output / 'summary.md').read_text()
        self.assertTrue(all(f'{name} — ' in report for name in names))
        self.assertLess(len(summary.encode()), 1024 * 1024)
        shown = sum(f'{name} — ' in summary for name in names)
        self.assertGreater(shown, 0)
        self.assertIn(f'\n{len(names) - shown} touched requirements are not shown here', summary)


class LaneTestCase(RepositoryTestCase):
    """One mapped test, and the class a workflow and a build script put it in."""

    def setUp(self):
        super().setUp()
        self.jvm_source(java_test(VERIFIED))

    def lane(self, workflow, build=None):
        self.write('.github/workflows/ci.yml', workflow)
        if build is not None:
            self.write('bundles/demo/build.gradle', build)
        coverage, ((_, lane_class, _),) = self.coverage()
        self.assertEqual('default-lane' if lane_class == 'default-lane' else 'partial', coverage)
        return lane_class

    def workflow(self, on='{pull_request: }', run='./gradlew :demo:test', job='', step=''):
        return (f'on: {on}\njobs:\n  test:\n    runs-on: ubuntu-latest\n{job}    steps:\n'
                f'      - run: |\n          {run}\n{step}')


# @Verifies("CONV-403")
class LaneTest(LaneTestCase):

    def test_triggers(self):
        for on, expected in (
                ('{pull_request: }', 'default-lane'), ('pull_request', 'default-lane'),
                ('[push, workflow_dispatch]', 'default-lane'),
                ('{push: {branches: [main]}}', 'default-lane'), ('{push: }', 'default-lane'),
                ('{push: {tags: ["v*"]}}', 'opt-in'),
                ('{push: {branches: ["release/v*"], tags: ["v*"]}}', 'opt-in'),
                ('{push: {branches: ["release/v*"]}}', 'opt-in'),
                ('{push: {branches: release/v1}}', 'opt-in'),
                ('{pull_request_target: }', 'default-lane'),
                ('{schedule: [{cron: "0 0 * * 0"}]}', 'opt-in'),
                ('{workflow_dispatch: }', 'opt-in'), ('{workflow_call: }', 'opt-in'),
                ('{schedule: [{cron: "0 0 * * 0"}], pull_request: }', 'default-lane')):
            with self.subTest(on=on):
                self.assertEqual(expected, self.lane(self.workflow(on=on)))

    def test_conditions_on_the_event(self):
        for condition, expected in (
                ("github.event_name == 'pull_request'", 'default-lane'),
                ("github.event_name == 'push'", 'default-lane'),
                ("github.event_name == 'push' || github.event_name == 'schedule'", 'default-lane'),
                ("github.event_name == 'schedule'", 'opt-in'),
                ("needs.Build.outputs.enabled == 'true'", 'default-lane'), ('always()', 'default-lane')):
            with self.subTest(condition=condition):
                self.assertEqual(expected, self.lane(self.workflow(job=f'    if: {condition}\n')))
                self.assertEqual(expected, self.lane(self.workflow(step=f'        if: {condition}\n')))

    def test_a_reusable_workflow_takes_the_class_of_its_caller(self):
        called = self.workflow(on='{workflow_call: }')
        self.write('.github/workflows/caller.yml',
                   'on: {pull_request: }\njobs:\n  call:\n    uses: ./.github/workflows/ci.yml\n')
        self.assertEqual('default-lane', self.lane(called))
        self.write('.github/workflows/caller.yml',
                   'on: {push: {tags: ["v*"]}}\njobs:\n  call:\n    uses: ./.github/workflows/ci.yml\n')
        self.assertEqual('opt-in', self.lane(called))
        self.write('.github/workflows/caller.yml',
                   'on: {pull_request: }\njobs:\n  call:\n    uses: ./.github/workflows/absent.yml\n')
        self.assertEqual('opt-in', self.lane(called))

    def test_commands(self):
        for run, expected in (
                ('./gradlew :demo:test', 'default-lane'), ('./gradlew test', 'default-lane'),
                ('./gradlew :demo:classes', 'not-run'), ('./gradlew build', 'default-lane'),
                ('./gradlew :demo:check', 'default-lane'), ('./gradlew check -x test', 'not-run'),
                ('./gradlew :other:test', 'not-run'),
                ('./gradlew :test', 'not-run'), ('./gradlew demo:test', 'default-lane'),
                ('./gradlew :demo:test -x :demo:test', 'not-run'),
                ('./gradlew -x test :demo:test', 'not-run'),
                ('cd . && ./gradlew :demo:test | tee log', 'default-lane'),
                ('./gradlew classes; ./gradlew :demo:test', 'default-lane'),
                ('./gradlew classes && echo :demo:test', 'not-run'),
                ('./gradlew classes; echo :demo:test', 'not-run'),
                ('# ./gradlew :demo:test', 'not-run'),
                ('./gradlew \\\n            :demo:test --info', 'default-lane'),
                ('./gradlew classes\\\n          :demo:test', 'default-lane'),
                ("./gradlew :demo:test --tests 'demo.SampleTest'", 'default-lane'),
                ("./gradlew :demo:test --tests '*SampleTest'", 'default-lane'),
                ('./gradlew :demo:test --tests demo.SampleTest.holds', 'default-lane'),
                ('./gradlew :demo:test --tests demo.OtherTest', 'not-run'),
                ('./gradlew :demo:test --tests demo.SampleTest.other', 'not-run')):
            with self.subTest(run=run):
                self.assertEqual(expected, self.lane(self.workflow(run=run)))

    def test_the_spelled_out_exclusion(self):
        self.assertEqual('not-run', self.lane(self.workflow(
            run='./gradlew test --exclude-task :demo:test')))

    def test_matrix_axes(self):
        """GitHub's rules: the product of the axes, less `exclude`, extended by `include`."""
        run = './gradlew :${{ matrix.module }}:test'
        for matrix, expected in (
                ('{module: [other, demo], os: [a, b]}', 'default-lane'),
                ('{module: [other, demo], exclude: [{module: demo}]}', 'not-run'),
                ('{module: [other, demo], os: [a, b], exclude: [{module: demo, os: a}]}',
                 'default-lane'),
                ('{module: [other], include: [{module: demo}]}', 'default-lane'),
                ('{module: [other], include: [{module: other, os: a}]}', 'not-run'),
                ('{os: [a], include: [{os: a, module: demo}]}', 'default-lane'),
                ('{os: [a], include: [{os: b, module: demo}]}', 'default-lane'),
                ('{os: [a], include: [{module: demo}]}', 'default-lane'),
                ('{include: [{module: demo}, {module: other}]}', 'default-lane'),
                ('{include: [{module: other}, {module: demo}]}', 'default-lane'),
                ('"${{ fromJSON(needs.x.outputs.y) }}"', 'not-run'),
                ('{include: "${{ fromJSON(needs.x.outputs.y) }}"}', 'not-run'),
                ('{module: [demo], include: "${{ fromJSON(needs.x.outputs.y) }}"}', 'default-lane'),
                ('{module: [demo], exclude: "${{ fromJSON(needs.x.outputs.y) }}"}', 'default-lane')):
            with self.subTest(matrix=matrix):
                self.assertEqual(expected, self.lane(self.workflow(
                    run=run, job=f'    strategy:\n      matrix: {matrix}\n')))

    def test_an_include_that_fits_a_combination_adds_to_it(self):
        """GitHub adds the entry's values to the combination and starts no job of its own."""
        job = ('    strategy:\n      matrix: {module: [other, demo], '
               'include: [{module: demo, more: "-x test"}]}\n')
        self.assertEqual('not-run', self.lane(self.workflow(
            run='./gradlew :${{ matrix.module }}:test ${{ matrix.more }}', job=job)))

    def test_a_workflow_file_of_either_suffix(self):
        self.write('.github/workflows/other.yaml', self.workflow())
        self.assertEqual('default-lane', self.lane(self.workflow(run='true')))

    def test_a_job_is_labelled_with_its_matrix_values(self):
        self.write('.github/workflows/ci.yml', self.workflow(
            on='{workflow_dispatch: }',
            job='    name: Tests (${{ matrix.os }})\n    strategy: {matrix: {os: [a, b]}}\n'))
        self.assertEqual('ci.yml / Tests (a), ci.yml / Tests (b)', self.coverage()[1][0][2])

    def test_a_restricted_step_leaves_the_rest_of_its_job_a_default_lane(self):
        workflow = self.workflow(run='./gradlew :demo:test',
                                 step="        if: github.event_name == 'schedule'\n")
        self.assertEqual('opt-in', self.lane(workflow))
        self.assertEqual('default-lane',
                         self.lane(workflow + '      - run: ./gradlew :demo:test\n'))

    def test_a_caller_restricted_to_other_events(self):
        self.write('.github/workflows/caller.yml',
                   "on: {pull_request: }\njobs:\n  call:\n    if: github.event_name == 'schedule'\n"
                   '    uses: ./.github/workflows/ci.yml\n')
        self.assertEqual('opt-in', self.lane(self.workflow(on='{workflow_call: }')))

    def test_matrix_values_are_substituted(self):
        matrix = ('    strategy:\n      matrix:\n        include:\n'
                  '          - {os: a, lane: {tasks: ":other:test"}}\n'
                  '          - {os: b, lane: {tasks: ":demo:test --info"}}\n')
        run = './gradlew ${{ matrix.lane.tasks }} -Pos=${{ matrix.os }}'
        self.assertEqual('default-lane', self.lane(self.workflow(run=run, job=matrix)))
        self.assertEqual('not-run',
                         self.lane(self.workflow(run=run, job=matrix.replace(':demo:', ':third:'))))
        listed = '    strategy:\n      matrix:\n        module: [other, demo]\n'
        self.assertEqual('default-lane', self.lane(
            self.workflow(run='./gradlew :${{ matrix.module }}:test', job=listed)))

    def test_an_expression_that_is_no_matrix_value_is_dropped(self):
        run = "./gradlew :demo:test ${{ needs.a.outputs.b == 'true' && '-Pcoverage' || '' }} --info"
        self.assertEqual('default-lane', self.lane(self.workflow(run=run)))
        job = '    strategy: {matrix: {lane: [{os: a}], os: [b]}}\n'
        for expression in ('matrix.lane', 'matrix.os.name', 'matrix.absent',
                           'inputs.a ||\n          inputs.b'):
            with self.subTest(expression=expression):
                self.assertEqual('default-lane', self.lane(self.workflow(
                    run=f'./gradlew ${{{{ {expression} }}}} :demo:test', job=job)))

    def test_the_reason_names_every_opt_in_lane(self):
        self.write('.github/workflows/ci.yml', self.workflow(on='{schedule: [{cron: "0 0 * * 0"}]}'))
        self.write('.github/workflows/manual.yml',
                   self.workflow(on='{workflow_dispatch: }', job='    name: By hand\n'))
        self.assertEqual([('demo.SampleTest#holds', 'opt-in', 'ci.yml / test, manual.yml / By hand')],
                         self.coverage()[1])

    def test_no_lane(self):
        self.assertEqual('not-run', self.lane(self.workflow(run='true')))
        self.assertEqual('no lane runs its test task', self.coverage()[1][0][2])

    def test_python_discovery(self):
        self.write('checks/tests/test_demo.py',
                   '# @Verifies("FIX-101")\nclass DemoTest:\n    def test_a(self): pass\n')
        for run, directory, expected in (
                ("python3 -m unittest discover -s checks/tests -p 'test_*.py'", '', 'default-lane'),
                ('python3 -B -m unittest discover -s checks/tests', '', 'default-lane'),
                ('"$RUNNER_TEMP/bin/python" -m unittest discover', 'checks/tests', 'default-lane'),
                ('python3 -m coverage run -m unittest discover -s checks/tests', '', 'default-lane'),
                ("python3 -m unittest discover -s checks/tests -p 'test_other.py'", '', 'not-run'),
                ('python3 -m unittest test_other', 'checks/tests', 'not-run'),
                ('python3 -m unittest discover -s checks', '', 'not-run'),
                ('python3 -m unittest discover -s other', '', 'not-run')):
            with self.subTest(run=run, directory=directory):
                step = f'        working-directory: {directory}\n' if directory else ''
                self.write('.github/workflows/ci.yml', self.workflow(run=run, step=step))
                classes = {name: lane_class for name, lane_class, _ in self.coverage()[1]}
                self.assertEqual(expected, classes['checks/tests/test_demo.py::DemoTest'])

    def test_an_opt_in_python_lane(self):
        self.write('test_demo.py', '# @Verifies("FIX-101")\nclass DemoTest:\n'
                                   '    def test_a(self): pass\n')
        run = 'python3 -m unittest discover'
        self.write('.github/workflows/ci.yml', self.workflow(on='{workflow_dispatch: }', run=run))
        self.write('.github/workflows/weekly.yml',
                   self.workflow(on='{schedule: [{cron: "0 0 * * 0"}]}', run=run))
        verdicts = {name: rest for name, *rest in self.coverage()[1]}
        self.assertEqual(['opt-in', 'ci.yml / test, weekly.yml / test'],
                         verdicts['test_demo.py::DemoTest'])
        self.write('.github/workflows/weekly.yml', self.workflow(run=run))
        verdicts = {name: rest for name, *rest in self.coverage()[1]}
        self.assertEqual(['default-lane', 'weekly.yml / test'], verdicts['test_demo.py::DemoTest'])
        for name in ('ci', 'weekly'):
            self.write(f'.github/workflows/{name}.yml', self.workflow())
        verdicts = {name: rest for name, *rest in self.coverage()[1]}
        self.assertEqual(['not-run', 'no lane discovers its file'], verdicts['test_demo.py::DemoTest'])


# @Verifies("CONV-403")
class BuildScriptTest(LaneTestCase):
    """Which tests a lane's Gradle tasks select, read from the build scripts."""

    ISOLATED = ("def isolated = tasks.register('isolatedTest', Test) {\n"
                "    useJUnitPlatform()\n"
                "    filter { includeTestsMatching 'demo.SampleTest' }\n}\n")

    def test_a_path_exclude(self):
        for exclude, expected in (("exclude 'demo/SampleTest*.class'", 'not-run'),
                                  ("exclude 'demo/**'", 'not-run'),
                                  ("exclude '**/SampleTest.class'", 'not-run'),
                                  ("exclude 'demo/Sample.class'", 'default-lane'),
                                  ("exclude '*/Other*.class'", 'default-lane'),
                                  ("// exclude 'demo/SampleTest*.class'", 'default-lane')):
            with self.subTest(exclude=exclude):
                self.assertEqual(expected, self.lane(self.workflow(),
                                                     f'test {{\n    {exclude}\n}}\n'))

    def test_a_named_argument_of_another_call_is_no_selection(self):
        for call in ("inputs.files(fileTree(dir: 'src', include: '*/main/**'))",
                     "inputs.files(fileTree(dir: 'src',\n        exclude: 'demo/**'))",
                     "exclude group: 'demo'"):
            with self.subTest(call=call):
                self.assertEqual('default-lane',
                                 self.lane(self.workflow(), f'test {{\n    {call}\n}}\n'))

    def test_a_path_include(self):
        for include, expected in (("include 'demo/SampleTest*.class'", 'default-lane'),
                                  ("include('demo/**')", 'default-lane'),
                                  ("include 'other/**', 'demo/**'", 'default-lane'),
                                  ("include 'other/**'", 'not-run')):
            with self.subTest(include=include):
                self.assertEqual(expected, self.lane(self.workflow(), f'test {{ {include} }}\n'))

    def test_a_task_the_standard_task_depends_on(self):
        for wiring in ("tasks.named('test', Test).configure {\n"
                       "    exclude 'demo/SampleTest*.class'\n    dependsOn isolated\n}\n",
                       "test {\n    exclude 'demo/SampleTest*.class'\n"
                       "    dependsOn 'otherTask', 'isolatedTest'\n}\n",
                       "test { exclude 'demo/SampleTest*.class' }\ntest.dependsOn isolated\n",
                       "test { exclude 'demo/SampleTest*.class' }\n"
                       "tasks.named('test') { dependsOn tasks.named('isolatedTest') }\n"):
            with self.subTest(wiring=wiring):
                self.assertEqual('default-lane',
                                 self.lane(self.workflow(), self.ISOLATED + wiring))

    def test_a_dependency_on_a_task_path(self):
        self.assertEqual('default-lane', self.lane(self.workflow(), self.ISOLATED + (
            "test {\n    exclude 'demo/SampleTest*.class'\n    dependsOn ':demo:isolatedTest'\n}\n")))

    def test_dependencies_over_several_lines_and_providers(self):
        for depends in ("dependsOn 'a',\n        'isolatedTest'",
                        "dependsOn 'a', // the first\n        'isolatedTest'", 'dependsOn isolated.get()',
                        'dependsOn(isolated)', "dependsOn(\n        'isolatedTest'\n    )"):
            with self.subTest(depends=depends):
                self.assertEqual('default-lane', self.lane(self.workflow(), self.ISOLATED + (
                    f"test {{\n    exclude 'demo/SampleTest*.class'\n    {depends}\n}}\n")))

    def test_a_dependency_the_script_does_not_define(self):
        self.assertEqual('default-lane', self.lane(
            self.workflow(), 'test {\n    dependsOn classes, isolated\n}\n'))

    def test_a_template_in_a_build_script_hides_its_code(self):
        for text in ('"${project.findProperty("a") ?: "{"}"', "'${'"):
            with self.subTest(text=text):
                self.assertEqual('not-run', self.lane(
                    self.workflow(), f"description = {text}\ntest {{ exclude 'demo/SampleTest*.class' }}\n"))

    def test_the_forms_that_configure_a_named_task(self):
        for call in ("tasks.named('test', Test).configure {", "tasks.named('test') {",
                     "tasks.named('test'){", 'tasks.named("test").configure{'):
            with self.subTest(call=call):
                self.assertEqual('not-run', self.lane(
                    self.workflow(), f"{call}\n    exclude 'demo/SampleTest*.class'\n}}\n"))
        self.assertEqual('not-run', self.lane(
            self.workflow(run='./gradlew :demo:aTest'),
            "tasks.register('aTest', Test){ exclude 'demo/SampleTest*.class' }\n"))

    def test_a_dependency_ends_with_its_line(self):
        self.assertEqual('not-run', self.lane(
            self.workflow(), "test { exclude 'demo/SampleTest*.class' }\ntest.dependsOn 'other'\n"
            + self.ISOLATED))

    def test_a_task_held_in_a_variable(self):
        hidden = "test { exclude 'demo/SampleTest*.class' }\n"
        run = self.workflow(run='./gradlew :demo:isolatedTest')
        for assigned in ('= tasks', '=\n    tasks', '=tasks'):
            with self.subTest(assigned=assigned):
                self.assertEqual('default-lane', self.lane(
                    self.workflow(), self.ISOLATED.replace('= tasks', assigned) + hidden
                    + 'test.dependsOn isolated\n'))
        for configured in ('isolated.configure {', 'isolated {'):
            with self.subTest(configured=configured):
                self.assertEqual('not-run', self.lane(
                    run, self.ISOLATED + f"{configured} exclude 'demo/SampleTest*.class' }}\n"))
        self.assertEqual('default-lane', self.lane(run, self.ISOLATED.replace('SampleTest', 'OtherTest')
                         + "tasks.register('bTest', Test) {}\nisolated.dependsOn 'bTest'\n"))

    def test_a_statement_ends_with_its_line(self):
        for name in ('other', 'others'):
            self.assertEqual('not-run', self.lane(self.workflow(), self.ISOLATED + (
                f"test {{\n    exclude 'demo/SampleTest*.class'\n    dependsOn '{name}'\n"
                "    description = 'isolatedTest'\n}\n")))

    def test_a_task_of_another_type_selects_no_test(self):
        self.assertEqual('not-run', self.lane(
            self.workflow(run='./gradlew :demo:report'),
            "tasks.register('report', JavaExec) {\n    description = 'x'\n}\n"))

    def test_settings_of_several_blocks_add_up(self):
        blocks = ("test { exclude 'demo/SampleTest*.class' }\n", "test { exclude 'other/**' }\n")
        for build in (''.join(blocks), ''.join(reversed(blocks))):
            self.assertEqual('not-run', self.lane(self.workflow(), build))
        blocks = ("test { filter { includeTestsMatching 'demo.SampleTest' } }\n",
                  "test { filter { includeTestsMatching 'demo.OtherTest' } }\n")
        for build in (''.join(blocks), ''.join(reversed(blocks))):
            self.assertEqual('default-lane', self.lane(self.workflow(), build))
        blocks = "test { include 'demo/**' }\n", "test { include 'other/**' }\n"
        for build in (''.join(blocks), ''.join(reversed(blocks))):
            self.assertEqual('default-lane', self.lane(self.workflow(), build))
        self.jvm_source(java_test('  @Tag("slow")\n' + VERIFIED))
        for call, expected in (('includeTags', 'default-lane'), ('excludeTags', 'not-run')):
            blocks = [f"test {{ useJUnitPlatform {{ {call} '{tag}' }} }}\n" for tag in ('slow', 'other')]
            for build in (''.join(blocks), ''.join(reversed(blocks))):
                with self.subTest(build=build):
                    self.assertEqual(expected, self.lane(self.workflow(), build))

    def test_a_simple_class_name_in_a_filter(self):
        for pattern, expected in (('SampleTest', 'default-lane'), ('Sample*', 'default-lane'),
                                  ('SampleTest.holds', 'default-lane'), ('OtherTest', 'not-run'),
                                  ('sampleTest', 'not-run')):
            with self.subTest(pattern=pattern):
                self.assertEqual(expected, self.lane(self.workflow(
                    run=f"./gradlew :demo:test --tests '{pattern}'")))

    def test_a_simple_class_name_in_a_deeper_package(self):
        self.jvm_source(java_test(VERIFIED, package='demo.deep'))
        self.assertEqual('default-lane', self.lane(self.workflow(
            run='./gradlew :demo:test --tests SampleTest')))

    def test_a_module_whose_directory_is_not_set(self):
        """Gradle's default: the project's own name, below the root."""
        self.write('settings.gradle', "include(':demo')\n")
        (self.root / 'bundles/demo').rename(self.root / 'demo')
        self.write('demo/build.gradle', "test { exclude 'demo/Other*' }\n")
        self.assertEqual('default-lane', self.lane(self.workflow()))
        self.write('demo/build.gradle', "test { exclude 'demo/Sample*' }\n")
        self.assertEqual('not-run', self.lane(self.workflow()))

    def test_an_excluded_task_leaves_the_others(self):
        build = self.ISOLATED + "test { exclude 'demo/SampleTest*.class' }\n"
        for tasks in (':demo:test :demo:isolatedTest', ':demo:isolatedTest :demo:test'):
            with self.subTest(tasks=tasks):
                self.assertEqual('default-lane', self.lane(
                    self.workflow(run=f'./gradlew {tasks} -x :demo:test'), build))

    def test_a_nested_test_is_selected_with_its_top_level_class(self):
        self.jvm_source(java_test(f'  @Nested class Inner {{\n{VERIFIED}\n  }}'))
        for pattern in ('demo.SampleTest', 'demo.SampleTest$Inner', 'demo.SampleTest$Inner.holds'):
            with self.subTest(pattern=pattern):
                self.assertEqual('default-lane', self.lane(self.workflow(
                    run=f"./gradlew :demo:test --tests '{pattern}'")))
        self.assertEqual('not-run', self.lane(
            self.workflow(), "test { exclude 'demo/SampleTest*.class' }\n"))

    def test_only_the_exclusion_inside_the_block_is_guarded(self):
        self.jvm_source(java_test('  @Tag("slow")\n' + VERIFIED))
        guarded = "    if (project.hasProperty('light')) {\n        excludeTags 'heavy'\n    }\n"
        for block in (guarded + "    excludeTags 'slow'\n", "    excludeTags 'slow'\n" + guarded):
            with self.subTest(block=block):
                self.assertEqual('not-run', self.lane(
                    self.workflow(), f'test {{ useJUnitPlatform {{\n{block}}} }}\n'))

    def test_an_isolated_task_nobody_starts(self):
        self.assertEqual('not-run', self.lane(
            self.workflow(), self.ISOLATED + "test { exclude 'demo/SampleTest*.class' }\n"))

    def test_an_excluded_task_takes_its_own_dependencies_along(self):
        build = self.ISOLATED + ("test { exclude 'demo/SampleTest*.class' }\n"
                                 "test.dependsOn isolated\n")
        self.assertEqual('not-run', self.lane(
            self.workflow(run='./gradlew :demo:report -x :demo:test'),
            build + "tasks.named('report') { dependsOn tasks.named('test') }\n"))

    def test_a_dependency_the_root_script_declares_for_every_module(self):
        self.write('build.gradle', "subprojects {\n    tasks.named('report') {\n"
                                   "        dependsOn tasks.named('test')\n    }\n}\n")
        self.assertEqual('default-lane', self.lane(self.workflow(run='./gradlew :demo:report')))

    def test_generated_tasks(self):
        build = ("def modes = ['a', 'b'].collect { mode ->\n"
                 "    tasks.register(\"mode${mode.capitalize()}Test\", Test) {\n"
                 "        filter { includeTestsMatching 'demo.SampleTest' }\n    }\n}\n"
                 "test { exclude 'demo/SampleTest*.class' }\n")
        self.assertEqual('not-run', self.lane(self.workflow(), build))
        self.assertEqual('default-lane',
                         self.lane(self.workflow(), build + 'test { dependsOn modes }\n'))
        self.assertEqual('default-lane',
                         self.lane(self.workflow(run='./gradlew :demo:modeATest'), build))

    def test_a_filter_that_names_other_tests(self):
        for pattern, expected in (('demo.SampleTest', 'default-lane'), ('demo.*', 'default-lane'),
                                  ('demo.SampleTest.holds', 'default-lane'),
                                  ('demo.Sample', 'not-run'), ('demo.OtherTest', 'not-run')):
            with self.subTest(pattern=pattern):
                self.assertEqual(expected, self.lane(
                    self.workflow(),
                    f"test {{ filter {{ includeTestsMatching '{pattern}' }} }}\n"))

    def test_tags(self):
        self.write('bundles/demo/build.gradle', "test { useJUnitPlatform { excludeTags 'slow' } }\n"
                   "tasks.register('offlineTest', Test) {\n"
                   "    useJUnitPlatform { includeTags 'offline' }\n}\n")
        for run, tag, expected in ((':demo:test', '', 'default-lane'),
                                   (':demo:test', '@Tag("slow")', 'not-run'),
                                   (':demo:test', '@Tag("other")', 'default-lane'),
                                   (':demo:offlineTest', '', 'not-run'),
                                   (':demo:offlineTest', '@Tag("offline")', 'default-lane')):
            for place in ('type', 'method', 'supertype', 'enclosing'):
                with self.subTest(run=run, tag=tag, place=place):
                    self.jvm_source(java_test('', annotations=tag if place == 'supertype' else '',
                                               name='Base'), name='Base')
                    body = (tag if place == 'method' else '') + '\n' + VERIFIED
                    if place == 'enclosing':
                        body = f'  @Nested class Inner {{\n{VERIFIED}\n  }}'
                    source = java_test(body, annotations=tag if place in ('type', 'enclosing') else '')
                    self.jvm_source(source.replace('SampleTest {', 'SampleTest extends Base {'))
                    self.assertEqual(expected, self.lane(self.workflow(run=f'./gradlew {run}')))

    def test_a_tag_whose_name_the_build_computes(self):
        """Only a literal first argument names an excluded tag; Gradle excludes no `fast` here."""
        self.jvm_source(java_test('  @Tag("fast")\n' + VERIFIED))
        self.assertEqual('default-lane', self.lane(self.workflow(), build=(
            "test {\n  useJUnitPlatform { excludeTags mode == 'fast' ? 'slow' : 'other' }\n}\n")))

    def test_an_exclusion_behind_a_project_property(self):
        self.jvm_source(java_test('  @Tag("heavy")\n' + VERIFIED))
        build = ("test {\n    useJUnitPlatform {\n        if (project.hasProperty('light')) {\n"
                 "            excludeTags 'heavy'\n        }\n    }\n}\n"
                 "tasks.register('otherTest', Test) { useJUnitPlatform() }\n")
        self.assertEqual('default-lane', self.lane(self.workflow(), build))
        for option in ('-Plight=true', '-Plight'):
            self.assertEqual('not-run', self.lane(
                self.workflow(run=f'./gradlew :demo:test {option}'), build))

    def test_an_exclusion_behind_a_guard_that_names_no_property(self):
        """A guard whose property no literal states leaves the exclusion unconditional."""
        self.jvm_source(java_test('  @Tag("heavy")\n' + VERIFIED))
        computed = ("def flag = 'light'\n"
                    "test {\n    useJUnitPlatform {\n        if (project.hasProperty(flag)) {\n"
                    "            excludeTags 'heavy'\n        }\n    }\n}\n")
        for run in ('./gradlew :demo:test', './gradlew :demo:test -Plight=true'):
            with self.subTest(run=run):
                self.assertEqual('not-run', self.lane(self.workflow(run=run), computed))


# @Verifies("CONV-403")
class GateTest(RepositoryTestCase):

    def classify(self, body=VERIFIED, annotations='', command='./gradlew :demo:test', env='',
                 build='test { useJUnitPlatform() }\n', runner='ubuntu-latest', header=''):
        self.write('bundles/demo/build.gradle', build)
        self.write('.github/workflows/ci.yml',
                   f'on: {{pull_request: }}\njobs:\n  test:\n    runs-on: {runner}\n    steps:\n'
                   f'      - run: {command}\n{env}')
        self.jvm_source(java_test(body, annotations=annotations, header=header))
        return self.coverage()[1][0][1:]

    def test_an_unconditional_test(self):
        self.assertEqual('default-lane', self.classify()[0])

    def test_disabled(self):
        for annotation in ('@Disabled', '@Disabled("reason")', '@Ignore',
                           '@org.junit.jupiter.api.Disabled'):
            with self.subTest(annotation=annotation):
                self.assertEqual(('not-run', 'disabled'),
                                 self.classify('  ' + annotation + '\n' + VERIFIED))
                self.assertEqual(('not-run', 'disabled'), self.classify(annotations=annotation))

    def test_operating_systems(self):
        for annotation, runner, expected in (
                ('@EnabledOnOs(OS.LINUX)', 'ubuntu-latest', 'default-lane'),
                ('@EnabledOnOs({OS.LINUX, OS.MAC})', 'macos-latest', 'default-lane'),
                ('@EnabledOnOs(OS.WINDOWS)', 'ubuntu-latest', 'not-run'),
                ('@DisabledOnOs(OS.WINDOWS)', 'ubuntu-latest', 'default-lane'),
                ('@DisabledOnOs(OS.LINUX)', 'ubuntu-24.04-arm', 'not-run'),
                ('@DisabledOnOs(OS.WINDOWS)', 'windows-latest', 'not-run')):
            with self.subTest(annotation=annotation, runner=runner):
                self.assertEqual(expected,
                                 self.classify(annotations=annotation, runner=runner)[0])

    def test_the_operating_systems_of_a_matrix(self):
        matrix = '    strategy: {matrix: {os: [ubuntu-latest, macos-latest]}}\n'
        for annotation, expected in (('@EnabledOnOs(OS.MAC)', 'default-lane'),
                                     ('@EnabledOnOs(OS.WINDOWS)', 'not-run')):
            with self.subTest(annotation=annotation):
                self.assertEqual(expected, self.classify(
                    annotations=annotation, runner='${{ matrix.os }}', env=matrix)[0])

    def test_a_system_property_condition(self):
        body = '  @EnabledIfSystemProperty(named = "demo.run", matches = "true|on")\n' + VERIFIED
        for command, expected in (('./gradlew :demo:test', 'not-run'),
                                  ('./gradlew :demo:test -Ddemo.run=true', 'default-lane'),
                                  ('./gradlew :demo:test -Ddemo.run=truest', 'not-run'),
                                  ('./gradlew :demo:test -Ddemo.other=true', 'not-run')):
            with self.subTest(command=command):
                self.assertEqual(expected, self.classify(body, command=command)[0])
        self.assertEqual('needs system property demo.run', self.classify(body)[1])

    def test_a_pattern_with_escapes(self):
        body = '  @EnabledIfSystemProperty(named = "demo.run", matches = "\\\\d+")\n' + VERIFIED
        self.assertEqual('default-lane',
                         self.classify(body, command='./gradlew :demo:test -Ddemo.run=12')[0])
        self.assertEqual('not-run',
                         self.classify(body, command='./gradlew :demo:test -Ddemo.run=x')[0])

    def test_a_condition_whose_arguments_are_no_literals(self):
        for annotation in ('@EnabledIfSystemProperty(named = NAME, matches = "true")',
                           '@EnabledIfSystemProperty(named = "a", matches = "(")'):
            with self.subTest(annotation=annotation):
                self.assertEqual(('not-run', 'conditional on @EnabledIfSystemProperty'),
                                 self.classify(f'  {annotation}\n' + VERIFIED))
        self.assertEqual(('not-run', 'conditional on @EnabledOnOs'),
                         self.classify('  @EnabledOnOs(architectures = "aarch64")\n' + VERIFIED))

    def test_a_value_that_holds_an_equals_sign(self):
        body = '  @EnabledIfSystemProperty(named = "demo.run", matches = "a=b")\n' + VERIFIED
        self.assertEqual('default-lane',
                         self.classify(body, command='./gradlew :demo:test -Ddemo.run=a=b')[0])

    def test_the_reason_of_each_kind_of_condition(self):
        for annotation, reason in (
                ('@DisabledIfSystemProperty(named = "a", matches = "b")', 'refuses system property a'),
                ('@EnabledOnOs({OS.WINDOWS, OS.MAC})', 'runs only on MAC, WINDOWS'),
                ('@DisabledOnOs(OS.LINUX)', 'does not run on LINUX')):
            with self.subTest(annotation=annotation):
                self.assertEqual(('not-run', reason), self.classify(
                    f'  {annotation}\n' + VERIFIED, command='./gradlew :demo:test -Da=b'))

    def test_a_disabling_condition(self):
        body = '  @DisabledIfSystemProperty(named = "demo.off", matches = "true")\n' + VERIFIED
        self.assertEqual('default-lane', self.classify(body)[0])
        self.assertEqual('not-run',
                         self.classify(body, command='./gradlew :demo:test -Ddemo.off=true')[0])

    def test_an_environment_condition(self):
        body = '  @EnabledIfEnvironmentVariable(named = "DEMO", matches = "1")\n' + VERIFIED
        self.assertEqual(('not-run', 'needs environment variable DEMO'), self.classify(body))
        self.assertEqual('default-lane',
                         self.classify(body, env="        env: {DEMO: '1'}\n")[0])
        self.assertEqual('default-lane',
                         self.classify(body, env="    env: {DEMO: '1'}\n")[0])
        self.assertEqual('default-lane', self.classify(body, command='DEMO=1 ./gradlew :demo:test')[0])
        self.assertEqual('not-run', self.classify(body, command='DEMO=1=1 ./gradlew :demo:test')[0])
        self.assertEqual('default-lane', self.classify(
            body.replace('"1"', '"1=1"'), command='DEMO=1=1 ./gradlew :demo:test')[0])
        self.assertEqual('default-lane', self.classify(
            body, env="        env: {DEMO: '${{ matrix.a }}'}\n    strategy: {matrix: {a: ['0', '1']}}\n")[0])

    def test_an_assumption_on_a_variable(self):
        body = ('  @Test\n  @Verifies("FIX-101")\n  void holds() {\n'
                '    assumeTrue("1".equals(System.getenv("DEMO")));\n  }')
        self.assertEqual(('not-run', 'needs environment variable DEMO'), self.classify(body))
        self.assertEqual('default-lane',
                         self.classify(body, env="        env: {DEMO: '1'}\n")[0])
        self.assertEqual('not-run', self.classify(body, command='./gradlew :demo:test -DDEMO=1')[0])

    def test_assumptions(self):
        for assumption, given in (
                ('assumeTrue(Boolean.getBoolean("demo.run"));', '-Ddemo.run=true'),
                ('assumeTrue("true".equals(System.getProperty("demo.run")), "opt-in");',
                 '-Ddemo.run=true'),
                ('Assumptions.assumeTrue(\n        "x".equals(System.getProperty("demo.run")));',
                 '-Ddemo.run=x')):
            with self.subTest(assumption=assumption):
                body = f'  @Test\n  @Verifies("FIX-101")\n  void holds() {{\n    {assumption}\n  }}'
                self.assertEqual(('not-run', 'needs system property demo.run'), self.classify(body))
                self.assertEqual('default-lane', self.classify(
                    body, command=f'./gradlew :demo:test {given}')[0])

    def test_what_an_assumption_requires_of_the_value(self):
        for assumption, value, runs in (
                ('assumeTrue("x".equals(System.getProperty("a")));', 'y', False),
                ('assumeTrue(System.getProperty("a", "").equals("x"));', 'x', True),
                ('assumeTrue(System.getProperty("a", "").equals("x"));', 'y', False),
                ('assumeTrue(System.getProperty("a") != null);', 'y', True),
                ('assumeTrue(System.getProperty("a") != null);', None, False),
                ('assumeTrue(Boolean.getBoolean("a"));', 'false', False),
                ('assumeTrue(!Boolean.getBoolean("a"));', 'true', False),
                ('assumeTrue(!Boolean.getBoolean("a"));', None, True),
                ('assumeTrue(! Boolean.getBoolean("a"));', None, True),
                ('assumeTrue("x".equals(System.getProperty("a", "x")));', None, True),
                ('assumeTrue("x".equals(System.getProperty("a", "x")));', 'y', False),
                ('assumeTrue("x".equals(System.getProperty("a", "y")));', None, False),
                ('assumeTrue(Boolean.parseBoolean(System.getProperty("a", "true")));', None, True),
                ('assumeTrue(Boolean.parseBoolean(System.getProperty("a", "true")));',
                 'false', False),
                ('assumeTrue(Boolean.parseBoolean(System.getProperty("a", "false")));',
                 None, False),
                ('assumeTrue(Boolean.parseBoolean(System.getProperty("a", "false")));',
                 'TRUE', True),
                ('assumeTrue(!Boolean.parseBoolean(System.getProperty("a", "true")));',
                 None, False),
                ('assumeTrue(!Boolean.parseBoolean(System.getProperty("a", "true")));',
                 'false', True),
                ('assumeTrue(Boolean.getBoolean("a"));', 'TRUE', True),
                ('assumeTrue(!Boolean.getBoolean("a"));', 'TRUE', False),
                ('assumeTrue("X".equalsIgnoreCase(System.getProperty("a")));', 'x', True),
                ('assumeTrue(!"X".equalsIgnoreCase(System.getProperty("a")));', 'x', False),
                ('assumeTrue("X".equals(System.getProperty("a")));', 'X', True),
                ('assumeTrue("X".equals(System.getProperty("a")));', 'x', False),
                ('assumeTrue(System.getProperty("a").equalsIgnoreCase("X"));', 'x', True),
                ('assumeTrue(!System.getProperty("a").equalsIgnoreCase("X"));', 'x', False),
                ('assumeTrue(System.getProperty("a").equals("X"));', 'X', True),
                ('assumeTrue(System.getProperty("a").equals("X"));', 'x', False)):
            with self.subTest(assumption=assumption, value=value):
                body = f'  @Test\n  @Verifies("FIX-101")\n  void holds() {{\n    {assumption}\n  }}'
                command = './gradlew :demo:test' + (f' -Da={value}' if value else '')
                self.assertEqual('default-lane' if runs else 'not-run',
                                 self.classify(body, command=command)[0])

    def test_a_negation_of_the_whole_comparison(self):
        """`!` binds the comparison, wherever the compared value stands, and two `!` cancel."""
        for assumption, value, runs in (
                ('assumeTrue(!"true".equals(System.getProperty("a")));', None, True),
                ('assumeTrue(!"true".equals(System.getProperty("a")));', 'true', False),
                ('assumeTrue(!"true".equals(System.getProperty("a")));', 'x', True),
                ('assumeFalse(!"true".equals(System.getProperty("a")));', None, False),
                ('assumeFalse(!"true".equals(System.getProperty("a")));', 'true', True),
                ('assumeTrue(ready && !"true".equalsIgnoreCase(System.getProperty("a")));',
                 'true', False),
                ('assumeTrue(!System.getProperty("a", "x").equals("x"));', None, False),
                ('assumeTrue(!System.getProperty("a", "x").equals("x"));', 'y', True),
                ('assumeTrue(!!"true".equals(System.getProperty("a")));', None, False),
                ('assumeTrue(!!"true".equals(System.getProperty("a")));', 'true', True),
                ('assumeTrue(!!Boolean.getBoolean("a"));', None, False),
                ('assumeTrue(!!Boolean.getBoolean("a"));', 'true', True)):
            with self.subTest(assumption=assumption, value=value):
                body = f'  @Test\n  @Verifies("FIX-101")\n  void holds() {{\n    {assumption}\n  }}'
                command = './gradlew :demo:test' + (f' -Da={value}' if value else '')
                self.assertEqual('default-lane' if runs else 'not-run',
                                 self.classify(body, command=command)[0])

    def test_an_assumption_whose_spelling_is_not_read(self):
        """A spelling CONV-403 does not list is refused, never guessed in either direction."""
        for assumption, quoted in (
                ('assumeTrue(!(Boolean.getBoolean("a")));', '!(Boolean.getBoolean("a"))'),
                ('assumeTrue(!(System.getProperty("a") == null));',
                 '!(System.getProperty("a") == null)'),
                ('assumeTrue(other || Boolean.getBoolean("a"));',
                 'other || Boolean.getBoolean("a")'),
                ('assumeTrue(Boolean.getBoolean("a") || other);',
                 'Boolean.getBoolean("a") || other'),
                ('assumeTrue(ready ? Boolean.getBoolean("a") : false);',
                 'ready ? Boolean.getBoolean("a") : false'),
                ('assumeTrue(ready || other && Boolean.getBoolean("a"));',
                 'ready || other && Boolean.getBoolean("a")'),
                ('assumeTrue(Boolean.getBoolean("a") && other || ready);',
                 'Boolean.getBoolean("a") && other || ready'),
                ('assumeTrue(ready || other && "true".equals(System.getProperty("a")));',
                 'ready || other && "true".equals(System.getProperty("a"))'),
                ('assumeTrue(ready ? other : third && Boolean.getBoolean("a"));',
                 'ready ? other : third && Boolean.getBoolean("a")'),
                ('assumeTrue(!(ready && Boolean.getBoolean("a") && other));',
                 '!(ready && Boolean.getBoolean("a") && other)'),
                ('assumeTrue(!(ready && "true".equals(System.getProperty("a")) && other));',
                 '!(ready && "true".equals(System.getProperty("a")) && other)'),
                ('assumeTrue((ready && Boolean.getBoolean("a")) && other);',
                 '(ready && Boolean.getBoolean("a")) && other'),
                ('assumeTrue((Boolean.getBoolean("a")));', '(Boolean.getBoolean("a"))'),
                ('assumeTrue(System.getProperty("a").equals(other));',
                 'System.getProperty("a").equals(other)'),
                ('assumeTrue(Boolean.valueOf(System.getProperty("a")));',
                 'Boolean.valueOf(System.getProperty("a"))')):
            for value in (None, 'true'):
                with self.subTest(assumption=assumption, value=value):
                    body = (f'  @Test\n  @Verifies("FIX-101")\n  void holds() {{\n'
                            f'    {assumption}\n  }}')
                    command = './gradlew :demo:test' + (f' -Da={value}' if value else '')
                    self.assertEqual(('not-run', f'cannot read the assumption {quoted}'),
                                     self.classify(body, command=command))

    def test_an_assumption_a_bracket_or_a_message_still_states(self):
        """A top-level `&&` chain is read; a `||` or a `?` a bracket or a message holds is not."""
        for assumption, value, runs in (
                ('assumeTrue((ready || other) && Boolean.getBoolean("a"));', 'true', True),
                ('assumeTrue((ready || other) && Boolean.getBoolean("a"));', None, False),
                ('assumeTrue(ready && Boolean.getBoolean("a") && other);', 'true', True),
                ('assumeTrue(ready && Boolean.getBoolean("a") && other);', None, False),
                ('assumeTrue(ready() && Boolean.getBoolean("a"));', 'true', True),
                ('assumeTrue(ready() && Boolean.getBoolean("a"));', None, False),
                ('assumeTrue(Boolean.getBoolean("a"), "a || b?");', 'true', True),
                ('assumeTrue(Boolean.getBoolean("a"), "a || b?");', None, False),
                ('assumeTrue(Boolean.getBoolean("a"), ready ? "on" : "off");', 'true', True),
                ('assumeTrue(Boolean.getBoolean("a"), ready ? "on" : "off");', None, False),
                ('assumeTrue("true".equals(System.getProperty("a")) && ready, "x ? y");',
                 'true', True),
                ('assumeTrue("true".equals(System.getProperty("a")) && ready, "x ? y");',
                 None, False)):
            with self.subTest(assumption=assumption, value=value):
                body = f'  @Test\n  @Verifies("FIX-101")\n  void holds() {{\n    {assumption}\n  }}'
                command = './gradlew :demo:test' + (f' -Da={value}' if value else '')
                self.assertEqual('default-lane' if runs else 'not-run',
                                 self.classify(body, command=command)[0])

    def test_an_assumption_over_a_constant(self):
        body = ('  static final String RUN = "demo.run";\n  @Test\n  @Verifies("FIX-101")\n'
                '  void holds() {\n    assumeTrue(Boolean.getBoolean(SampleTest.RUN), "x");\n  }')
        self.assertEqual(('not-run', 'needs system property demo.run'), self.classify(body))
        body = body.replace('RUN = "demo.run"', 'RUN = name()')
        self.assertEqual(('not-run', 'conditional on Boolean.getBoolean(SampleTest.RUN)'),
                         self.classify(body))

    def test_a_property_outside_the_assumption_is_no_condition(self):
        body = ('  @Test\n  @Verifies("FIX-101")\n  void holds() {\n    assumeTrue(isReady());\n'
                '    use(System.getProperty("demo.run"));\n  }\n'
                '  void other() { assumeTrue(Boolean.getBoolean("demo.other")); }')
        self.assertEqual('default-lane', self.classify(body)[0])

    def test_an_assumption_in_a_kotlin_expression_body(self):
        self.classify()
        (self.root / 'bundles/demo/src/test/java/demo/SampleTest.java').unlink()
        for body, expected in (
                ('= runTest {\n    assumeTrue(System.getenv("DEMO") != null)\n  }', 'not-run'),
                ('= check(assumeTrue(System.getenv("DEMO") != null))', 'not-run'),
                ('= check(1)\n  fun other() { assumeTrue(System.getenv("DEMO") != null) }',
                 'default-lane')):
            with self.subTest(body=body):
                self.jvm_source('package demo\nclass SampleTest {\n  @Test\n  @Verifies("FIX-101")\n'
                                f'  fun holds() {body}\n}}\n', language='kotlin')
                self.assertEqual(expected, self.coverage()[1][0][1])
        self.jvm_source('package demo\nclass SampleTest {\n  @Test\n  @Verifies("FIX-101")\n'
                        '  fun holds() = check(1)', language='kotlin')
        self.assertEqual('default-lane', self.coverage()[1][0][1])

    def test_an_assumption_that_a_property_is_absent(self):
        for assumption in ('assumeTrue(System.getProperty("demo.off") == null);',
                           'assumeFalse(Boolean.getBoolean("demo.off"));'):
            with self.subTest(assumption=assumption):
                body = f'  @Test\n  @Verifies("FIX-101")\n  void holds() {{\n    {assumption}\n  }}'
                self.assertEqual('default-lane', self.classify(body)[0])
                self.assertEqual('not-run', self.classify(
                    body, command='./gradlew :demo:test -Ddemo.off=true')[0])

    def test_assumptions_that_are_no_condition(self):
        for assumption in ('assumeTrue(System.getProperty("os.name").startsWith("Linux"));',
                           'assumeTrue(bean.isSupported());',
                           '// assumeTrue(Boolean.getBoolean("demo.run"));',
                           'String a = "assumeTrue(Boolean.getBoolean(\\"demo.run\\"))";'):
            with self.subTest(assumption=assumption):
                body = f'  @Test\n  @Verifies("FIX-101")\n  void holds() {{\n    {assumption}\n  }}'
                self.assertEqual('default-lane', self.classify(body)[0])

    def test_an_assumption_in_a_set_up_method_holds_for_the_type(self):
        for annotation in ('@BeforeEach', '@BeforeAll static', '@Before'):
            with self.subTest(annotation=annotation):
                body = (f'  {annotation} void prepare() {{ assumeTrue(Boolean.getBoolean("demo.run")); }}\n'
                        + VERIFIED)
                self.assertEqual('not-run', self.classify(body)[0])
        body = '  @Test void other() { assumeTrue(Boolean.getBoolean("demo.run")); }\n' + VERIFIED
        self.assertEqual('default-lane', self.classify(body)[0])

    def test_the_build_script_supplies_a_default(self):
        body = ('  @Test\n  @Verifies("FIX-101")\n  void holds() {\n'
                '    assumeTrue(Boolean.getBoolean("demo.run"));\n  }')
        for setting, expected in (
                ("systemProperty 'demo.run', 'true'", 'default-lane'),
                ("systemProperty 'demo.run', System.getProperty('demo.run', 'true')", 'default-lane'),
                ('systemProperty "demo.run", System.getProperty("demo.run", "false")', 'not-run'),
                ("systemProperty 'demo.run', System.getProperty('demo.run')", 'not-run'),
                ("systemProperty 'demo.run', true", 'default-lane'),
                ("systemProperty('demo.run',\n    true)", 'default-lane'),
                ("systemProperty(\n    'demo.run',\n    true\n  )", 'default-lane'),
                ("systemProperty 'demo.run', false", 'not-run'),
                ("systemProperty 'demo.run', computed", 'not-run')):
            with self.subTest(setting=setting):
                self.assertEqual(expected,
                                 self.classify(body, build=f'test {{\n  {setting}\n}}\n')[0])

    def test_a_system_property_whose_name_the_build_computes(self):
        """Only a literal first argument names a property, so `each { k -> ... }` names none."""
        build = ("test {\n  useJUnitPlatform()\n"
                 "  ['demo.a', 'demo.b'].each { k -> systemProperty k,"
                 " System.getProperty(k, 'false') }\n}\n")
        for assumption, expected in (('System.getProperty("false") == null', 'default-lane'),
                                     ('Boolean.getBoolean("demo.a")', 'not-run')):
            with self.subTest(assumption=assumption):
                body = ('  @Test\n  @Verifies("FIX-101")\n  void holds() {\n'
                        f'    assumeTrue({assumption});\n  }}')
                self.assertEqual(expected, self.classify(body, build=build)[0])

    def test_a_default_a_branch_of_the_build_script_decides(self):
        """Gradle applies a task's configuration in order; a branch decides at build time."""
        body = ('  @Test\n  @Verifies("FIX-101")\n  void holds() {\n'
                '    assumeTrue(Boolean.getBoolean("demo.run"));\n  }')
        guarded = "test {\n  if (ready) {\n    systemProperty 'demo.run', 'true'\n  }\n}\n"
        for build, expected in (
                (guarded, 'not-run'),
                ("test {\n  if (ready) {\n    systemProperty 'demo.other', 'true'\n"
                 "  } else {\n    systemProperty 'demo.run', 'true'\n  }\n}\n", 'not-run'),
                ("test {\n  if (ready) {\n    systemProperty 'demo.other', 'true'\n"
                 "  } else{\n    systemProperty 'demo.run', 'true'\n  }\n}\n", 'not-run'),
                ("test {\n  systemProperty 'demo.run', 'true'\n"
                 "  if (ready) {\n    systemProperty 'demo.run', 'false'\n  }\n}\n", 'not-run'),
                ("test {\n  if (ready) {\n    systemProperty 'demo.run', 'false'\n  }\n"
                 "  systemProperty 'demo.run', 'true'\n}\n", 'default-lane')):
            with self.subTest(build=build):
                self.assertEqual(expected, self.classify(body, build=build)[0])
        self.assertEqual('default-lane', self.classify(
            body, build=guarded, command='./gradlew :demo:test -Ddemo.run=true')[0])

    def test_a_branch_undecides_a_default_another_configuration_set(self):
        """Gradle applies every configuration of a task, so the last word is the branch's."""
        body = ('  @Test\n  @Verifies("FIX-101")\n  void holds() {\n'
                '    assumeTrue(Boolean.getBoolean("demo.run"));\n  }')
        branch = "  if (ready) {\n    systemProperty 'demo.run', 'false'\n  }\n"
        isolated = ("test {\n  systemProperty 'demo.run', 'true'\n}\n"
                    "tasks.register('otherTest', Test) {\n  useJUnitPlatform()\n" + branch + "}\n")
        self.assertEqual('not-run', self.classify(
            body, build=isolated, command='./gradlew :demo:otherTest')[0])
        self.write('build.gradle',
                   "subprojects {\n  test {\n    systemProperty 'demo.run', 'true'\n  }\n}\n")
        self.assertEqual('not-run', self.classify(body, build='test {\n' + branch + '}\n')[0])

    def test_an_undecided_default_decides_no_condition(self):
        """Unknown never counts as run: no shape of a condition reads an undecided value."""
        absent = ('  @Test\n  @Verifies("FIX-101")\n  void holds() {\n'
                  '    assumeTrue(System.getProperty("demo.off") == null);\n  }')
        disabled = '  @DisabledIfSystemProperty(named = "demo.off", matches = "true")\n' + VERIFIED
        branch = "test {\n  if (ready) {\n    systemProperty 'demo.off', 'true'\n  }\n}\n"
        for body in (absent, disabled):
            with self.subTest(body=body):
                self.assertEqual(('not-run', 'refuses system property demo.off'),
                                 self.classify(body, build=branch))
        self.assertEqual('not-run', self.classify(
            absent, build="test {\n  systemProperty 'demo.off', computed\n}\n")[0])
        self.write('build.gradle',
                   "subprojects {\n  test {\n    systemProperty 'demo.off', 'false'\n  }\n}\n")
        self.assertEqual('not-run', self.classify(absent, build=branch)[0])

    def test_an_isolated_task_keeps_the_defaults_of_the_standard_one(self):
        body = ('  @Test\n  @Verifies("FIX-101")\n  void holds() {\n'
                '    assumeTrue(Boolean.getBoolean("demo.run"));\n  }')
        build = ("test { systemProperty 'demo.run', 'VALUE' }\n"
                 "tasks.register('otherTest', Test) { useJUnitPlatform() }\n")
        for value, expected in (('true', 'default-lane'), ('false', 'not-run')):
            self.assertEqual(expected, self.classify(
                body, build=build.replace('VALUE', value), command='./gradlew :demo:otherTest')[0])

    def test_every_test_task_takes_a_configure_each_of_its_type(self):
        """Gradle applies `tasks.withType(Test).configureEach` to every Test task of the project."""
        needs = ('  @Test\n  @Verifies("FIX-101")\n  void holds() {\n'
                 '    assumeTrue(Boolean.getBoolean("demo.run"));\n  }')
        absent = ('  @Test\n  @Verifies("FIX-101")\n  void holds() {\n'
                  '    assumeTrue(System.getProperty("demo.run") == null);\n  }')
        every = ("tasks.withType(Test).configureEach {\n"
                 "  systemProperty 'demo.run', 'true'\n}\n")
        branched = ("tasks.withType(Test).configureEach {\n  if (ready) {\n"
                    "    systemProperty 'demo.run', 'true'\n  }\n}\n")
        standard = 'test { useJUnitPlatform() }\n'
        for body, build, expected in (
                (needs, standard + every, 'default-lane'),
                (absent, standard + every, 'not-run'),
                (needs, standard + branched, 'not-run'),
                (absent, standard + branched, 'not-run')):
            with self.subTest(body=body, build=build):
                self.assertEqual(expected, self.classify(body, build=build)[0])
        self.write('build.gradle', 'subprojects {\n' + every + '}\n')
        self.assertEqual('default-lane', self.classify(needs)[0])
        self.assertEqual('not-run', self.classify(absent)[0])

    def test_a_configure_each_the_tool_cannot_resolve(self):
        """A `configureEach` over tasks the reading cannot name decides no value, no selection."""
        needs = ('  @Test\n  @Verifies("FIX-101")\n  void holds() {\n'
                 '    assumeTrue(Boolean.getBoolean("demo.run"));\n  }')
        absent = ('  @Test\n  @Verifies("FIX-101")\n  void holds() {\n'
                  '    assumeTrue(System.getProperty("demo.run") == null);\n  }')
        standard = 'test { useJUnitPlatform() }\n'
        blocks = ("tasks.matching { it.name == 'test' }.configureEach {\n%s}\n",
                  "tasks.configureEach {\n%s}\n",
                  "tasks.withType(Test).matching { it.name == 'test' }.configureEach {\n%s}\n")
        for body in (needs, absent):
            for block in blocks:
                with self.subTest(body=body, block=block):
                    self.assertEqual('not-run', self.classify(
                        body, build=standard + block % "  systemProperty 'demo.run', 'true'\n")[0])
        for body, selection in (
                (VERIFIED, "  filter {\n    includeTestsMatching 'demo.SampleTest'\n  }\n"),
                (VERIFIED, "  include '**/SampleTest.class'\n"),
                (VERIFIED, "  exclude '**/OtherTest.class'\n"),
                ('  @Tag("fast")\n' + VERIFIED,
                 "  useJUnitPlatform {\n    includeTags 'fast'\n  }\n"),
                (VERIFIED, "  useJUnitPlatform {\n    excludeTags 'slow'\n  }\n")):
            with self.subTest(selection=selection):
                self.assertEqual('default-lane',
                                 self.classify(body, build='test {\n' + selection + '}\n')[0])
                self.assertEqual('not-run',
                                 self.classify(body, build=standard + blocks[0] % selection)[0])

    def test_a_configure_each_that_reaches_no_test_task(self):
        """A `configureEach` of another container or another task type configures no test."""
        build = ("test { useJUnitPlatform() }\n"
                 "configurations.matching { it.name == 'runtimeClasspath' }.configureEach {\n"
                 "  exclude group: 'org.example', module: 'demo'\n"
                 "  systemProperty 'demo.run', 'false'\n}\n"
                 "tasks.withType(JavaCompile).configureEach {\n"
                 "  systemProperty 'demo.run', 'false'\n}\n")
        absent = ('  @Test\n  @Verifies("FIX-101")\n  void holds() {\n'
                  '    assumeTrue(System.getProperty("demo.run") == null);\n  }')
        self.assertEqual('default-lane', self.classify(build=build)[0])
        self.assertEqual('default-lane', self.classify(absent, build=build)[0])

    def test_a_set_up_method_behind_an_annotation_of_the_repository(self):
        self.write('bundles/demo/src/test/java/demo/SirixSetUp.java',
                   'package demo;\n@BeforeEach\n@interface SirixSetUp {}\n')
        self.assertEqual(
            ('not-run', 'needs system property demo.run'),
            self.classify('  @SirixSetUp void prepare() '
                          '{ assumeTrue(Boolean.getBoolean("demo.run")); }\n' + VERIFIED))

    def test_a_condition_a_static_reading_cannot_decide(self):
        reason = ('not-run', 'conditional on @EnabledIf')
        self.assertEqual(reason, self.classify(annotations='@EnabledIf("demo.Feature#ready")'))
        self.assertEqual(('not-run', 'conditional on @DisabledIf'),
                         self.classify('  @DisabledIf("broken")\n' + VERIFIED))

    def test_a_condition_behind_an_annotation_of_the_repository(self):
        self.write('bundles/demo/src/test/java/demo/Planned.java',
                   'package demo;\n@EnabledIf("demo.Feature#ready")\n@interface Planned {}\n')
        self.assertEqual(('not-run', 'conditional on @EnabledIf'),
                         self.classify('  @Planned\n' + VERIFIED))
        self.write('bundles/demo/src/test/java/demo/Planned.java',
                   'package demo;\n@ExtendWith(Planned.Condition.class)\n@interface Planned {\n'
                   '  final class Condition implements ExecutionCondition {}\n}\n')
        self.assertEqual(('not-run', 'conditional on @Planned'),
                         self.classify('  @Planned\n' + VERIFIED))

    def test_an_extension_that_is_no_condition(self):
        self.write('bundles/demo/src/test/java/demo/Timer.java',
                   'package demo;\nfinal class Timer implements BeforeEachCallback {}\n')
        for extension in ('Timer.class', '{Timer.class, Unknown.class}'):
            with self.subTest(extension=extension):
                self.assertEqual('default-lane',
                                 self.classify(annotations=f'@ExtendWith({extension})')[0])
        self.write('bundles/demo/src/test/java/demo/Gate.java',
                   'package demo;\nfinal class Gate implements Other, ExecutionCondition {}\n')
        self.assertEqual(('not-run', 'conditional on @ExtendWith'),
                         self.classify(annotations='@ExtendWith({Timer.class, Gate.class})'))

    def test_annotations_that_carry_each_other(self):
        self.write('bundles/demo/src/test/java/demo/One.java',
                   'package demo;\n@Two @Documented\n@interface One {}\n')
        self.write('bundles/demo/src/test/java/demo/Two.java',
                   'package demo;\n@One @Disabled\n@interface Two {}\n')
        self.assertEqual(('not-run', 'disabled'), self.classify('  @One\n' + VERIFIED))
        self.assertEqual(('not-run', 'disabled'), self.classify('  @One @One\n' + VERIFIED))

    def test_a_condition_of_the_enclosing_type(self):
        self.assertEqual(('not-run', 'disabled'), self.classify(
            f'  @Nested class Inner {{\n{VERIFIED}\n  }}', annotations='@Disabled'))
        self.assertEqual('default-lane', self.classify(
            f'  @Nested @Disabled class Other {{}}\n  @Nested class Inner {{\n{VERIFIED}\n  }}')[0])

    def test_supertypes_in_every_position(self):
        self.write('bundles/demo/src/test/java/demo/Base.java',
                   'package demo;\n@Disabled\ninterface Base<T> {}\n')
        self.classify()
        for header in ('extends Base', 'extends Base<Map<String, List<Integer>>>', 'implements Base',
                       'extends Other implements Base', 'implements Other, Base<String>',
                       'implements Other,Base',
                       'extends demo.Base', 'extends Other<A, B>\n    implements Third,\n    Base',
                       'implements Base permits Other', 'extends Other<List<A>> implements Base'):
            with self.subTest(header=header):
                self.jvm_source(java_test(VERIFIED).replace('SampleTest {', f'SampleTest {header} {{'))
                self.assertEqual('disabled', self.coverage()[1][0][2])
        self.jvm_source(java_test(VERIFIED) + 'class Beside implements Base<String> {}\n')
        self.assertEqual('default-lane', self.coverage()[1][0][1])
        for header in ('extends Other<Base>', 'extends Other permits Base',
                       'extends Other permits Third, Base', 'extends Other<List<List<A>>, Base>'):
            with self.subTest(header=header):
                self.jvm_source(java_test(VERIFIED).replace('SampleTest {', f'SampleTest {header} {{'))
                self.assertEqual('default-lane', self.coverage()[1][0][1])
        (self.root / 'bundles/demo/src/test/java/demo/SampleTest.java').unlink()
        for header, expected in ((' : Base<Map<String, Int>>', 'not-run'),
                                 ('(a: Base) : Other(a)', 'default-lane'),
                                 (' : Other(), Base<Int> by x', 'not-run'),
                                 ('<T> : Other<T>() where T : Base<T>', 'default-lane'),
                                 (' :\n    Other(),\n    Base<Int>', 'not-run')):
            with self.subTest(header=header):
                self.jvm_source(f'package demo\nclass SampleTest{header} {{\n'
                                + VERIFIED.replace('void', 'fun') + '\n}\n', language='kotlin')
                self.assertEqual(expected, self.coverage()[1][0][1])

    def test_a_supertype_is_the_nearest_of_its_name(self):
        self.write('bundles/demo/src/test/java/other/Base.java',
                   'package other;\n@Disabled\nclass Base {}\n')
        self.write('bundles/demo/src/test/java/demo/Base.java', 'package demo;\nclass Base {}\n')
        self.classify()
        self.jvm_source(java_test(VERIFIED).replace('SampleTest {', 'SampleTest extends Base {'))
        self.assertEqual('default-lane', self.coverage()[1][0][1])
        self.write('bundles/demo/src/test/java/other/Base.java', 'package other;\nclass Base {}\n')
        self.write('bundles/demo/src/test/java/demo/Base.java',
                   'package demo;\n@Disabled\nclass Base {}\n')
        self.assertEqual('disabled', self.coverage()[1][0][2])

    def test_the_nearest_supertype_is_not_the_first_by_name(self):
        self.write('bundles/demo/src/test/java/abc/Base.java',
                   'package abc;\n@Disabled\nclass Base {}\n')
        self.write('bundles/demo/src/test/java/demo/Base.java', 'package demo;\nclass Base {}\n')
        self.jvm_source(java_test(VERIFIED).replace('SampleTest {', 'SampleTest extends Base {'))
        self.assertEqual('default-lane', self.coverage()[1][0][1])

    def test_a_supertype_reached_twice_does_not_end_the_search(self):
        self.jvm_source(java_test(VERIFIED).replace('SampleTest {', 'SampleTest implements A, B {')
                        + 'interface A extends C {}\ninterface B extends C {}\n'
                          'interface C extends D {}\n@Disabled\ninterface D {}\n')
        self.assertEqual('disabled', self.coverage()[1][0][2])

    def test_a_kotlin_supertype(self):
        self.jvm_source('package demo\n@Disabled\nabstract class Base\n', name='Base', language='kotlin')
        self.jvm_source('package demo\nclass SampleTest : Base() {\n'
                        + VERIFIED.replace('void', 'fun') + '\n}\n', language='kotlin')
        self.assertEqual('disabled', self.coverage()[1][0][2])

    def test_a_condition_of_a_supertype(self):
        self.write('bundles/demo/src/test/java/demo/Base.java',
                   'package demo;\n@Disabled\nabstract class Base {}\n')
        self.classify()
        self.jvm_source(java_test(VERIFIED).replace('SampleTest {', 'SampleTest extends Base {'))
        self.assertEqual('disabled', self.coverage()[1][0][2])
        (self.root / 'bundles/demo/src/test/java/demo/SampleTest.java').unlink()
        self.jvm_source('package demo\nclass SampleTest(val a: Int) : Base(), Other {\n'
                         + VERIFIED.replace('void', 'fun') + '\n}\n', language='kotlin')
        self.assertEqual('disabled', self.coverage()[1][0][2])

    def test_a_type_is_as_good_as_its_best_test(self):
        body = '  @Test @Disabled void a() {}\n  @Test void b() {}'
        self.assertEqual('default-lane', self.classify(body, annotations='@Verifies("FIX-101")')[0])
        body = '  @Test @Disabled void a() {}\n  @ParameterizedTest @Disabled void b(int i) {}'
        self.assertEqual(('not-run', 'disabled'),
                         self.classify(body, annotations='@Verifies("FIX-101")'))

    def test_a_type_whose_tests_are_nested_or_inherited(self):
        body = '  @Nested class Inner {\n    @Test void a() {}\n  }'
        self.assertEqual('default-lane', self.classify(body, annotations='@Verifies("FIX-101")')[0])
        self.write('bundles/demo/src/test/java/demo/Base.java',
                   'package demo;\nabstract class Base { @Test void a() {} }\n')
        self.jvm_source(java_test('', annotations='@Verifies("FIX-101")')
                         .replace('SampleTest {', 'SampleTest extends Base {'))
        self.assertEqual('default-lane', self.coverage()[1][0][1])

    def test_a_type_with_own_and_inherited_tests_is_as_good_as_the_best(self):
        conditional = '  @Test void {}() {{ assumeTrue(Boolean.getBoolean("a")); }}\n'
        for own, inherited, expected in (
                ('  @Test void own() {}\n', '  @Test @Disabled void a() {}\n', 'default-lane'),
                ('  @Test @Disabled void own() {}\n', '  @Test void a() {}\n', 'default-lane'),
                (conditional.format('own'), '  @Test void a() {}\n', 'default-lane'),
                ('  @Test @Disabled void own() {}\n',
                 '  @BeforeEach void setUp() {}\n  @Test @Disabled void a() {}\n', 'not-run')):
            for place in ('its own file', 'the same file'):
                with self.subTest(own=own, inherited=inherited, place=place):
                    base = f'abstract class Base {{\n{inherited}}}\n'
                    self.write('bundles/demo/src/test/java/demo/Base.java', 'package demo;\n'
                               + (base if place == 'its own file' else ''))
                    self.jvm_source(java_test(own, annotations='@Verifies("FIX-101")').replace(
                        'SampleTest {', 'SampleTest extends Base {')
                        + (base if place == 'the same file' else ''))
                    self.assertEqual(expected, self.coverage()[1][0][1])

    def test_an_annotated_test_answers_for_itself_only(self):
        self.jvm_source(java_test('  @Disabled\n' + VERIFIED).replace(
            'SampleTest {', 'SampleTest extends Base {') + 'abstract class Base { @Test void a() {} }\n')
        self.assertEqual(('not-run', 'disabled'), self.coverage()[1][0][1:])

    def test_marks_of_the_inheriting_type_hold_in_one_file_too(self):
        self.jvm_source(java_test('', annotations='@Verifies("FIX-101")\n@Disabled').replace(
            'SampleTest {', 'SampleTest extends Base {') + 'abstract class Base { @Test void a() {} }\n')
        self.assertEqual('disabled', self.coverage()[1][0][2])

    def test_a_nested_test_of_an_annotated_type_keeps_its_own_filter_name(self):
        command = "./gradlew :demo:test --tests 'demo.SampleTest${}'"
        body = '  @Nested class Inner {\n    @Test void a() {}\n  }'
        for name, expected in (('Inner', 'default-lane'), ('Other', 'not-run')):
            self.assertEqual(expected, self.classify(body, annotations='@Verifies("FIX-101")',
                                                     command=command.format(name))[0])

    def test_a_type_covers_its_own_tests_only(self):
        self.classify('  @Nested\n  @Verifies("FIX-101")\n  class Inner {\n    @Test @Disabled void a() {}\n'
                      '    void helper() {}\n  }\n  @Test void outside() {}')
        self.assertEqual(('not-run', 'disabled'), self.coverage()[1][0][1:])

    def test_inherited_tests_run_under_the_marks_of_the_type_that_inherits_them(self):
        self.write('bundles/demo/src/test/java/demo/Base.java',
                   'package demo;\nabstract class Base {\n  @Test @Tag("slow") void a() {}\n'
                   '  void helper() {}\n}\n')
        inheriting = java_test('', annotations='@Verifies("FIX-101")\n@Tag("quick")').replace(
            'SampleTest {', 'SampleTest extends Base {')
        self.classify(build="test { useJUnitPlatform { excludeTags 'none' } }\n")
        self.jvm_source(inheriting)
        self.assertEqual('default-lane', self.coverage()[1][0][1])
        for tag in ('slow', 'quick'):
            self.write('bundles/demo/build.gradle',
                       f"test {{ useJUnitPlatform {{ excludeTags '{tag}' }} }}\n")
            self.assertEqual('not-run', self.coverage()[1][0][1])
        self.write('bundles/demo/build.gradle', 'test {}\n')
        self.jvm_source(inheriting.replace('@Verifies', '@Disabled\n@Verifies'))
        self.assertEqual('disabled', self.coverage()[1][0][2])
        self.jvm_source(inheriting)
        self.write('.github/workflows/ci.yml', 'on: {pull_request: }\njobs:\n  a:\n'
                   '    runs-on: ubuntu-latest\n    steps:\n'
                   '      - run: ./gradlew :demo:test --tests demo.SampleTest\n')
        self.assertEqual('default-lane', self.coverage()[1][0][1])

    def test_an_opt_in_test_is_better_than_none(self):
        self.write('.github/workflows/weekly.yml',
                   'on: {workflow_dispatch: }\njobs:\n  a:\n    runs-on: ubuntu-latest\n    steps:\n'
                   '      - run: ./gradlew :demo:test -Da=b\n')
        body = ('  @Test @Disabled void a() {}\n'
                '  @Test @EnabledIfSystemProperty(named = "a", matches = "b") void b() {}')
        self.assertEqual(('opt-in', 'weekly.yml / a'),
                         self.classify(body, annotations='@Verifies("FIX-101")'))

    def test_a_test_outside_every_module(self):
        self.write('elsewhere/src/test/java/demo/SampleTest.java', java_test(VERIFIED))
        self.assertEqual(('not-run', 'no lane runs its test task'), self.coverage()[1][0][1:])
        (self.root / 'settings.gradle').unlink()
        self.assertEqual(('not-run', 'no lane runs its test task'), self.coverage()[1][0][1:])

    def test_a_requirement_is_as_good_as_its_best_test(self):
        self.classify(VERIFIED + '  @Test @Disabled @Verifies("FIX-101") void off() {}')
        self.assertEqual('default-lane', self.coverage()[0])

    def test_skipped_python_tests(self):
        self.write('.github/workflows/python.yml',
                   'on: {pull_request: }\njobs:\n  a:\n    runs-on: ubuntu-latest\n    steps:\n'
                   '      - run: python3 -m unittest discover -s tests\n')
        (self.root / 'bundles').rename(self.root / 'unused')
        for skip, expected in (('', 'default-lane'), ('@unittest.skip("later")', 'not-run'),
                               ('@unittest.skipIf(A, "b")', 'not-run'),
                               ('@skipUnless(A, "b")', 'not-run'), ('@patch("skip")', 'default-lane')):
            for place in ('class', 'method'):
                with self.subTest(skip=skip, place=place):
                    self.write('tests/test_demo.py', (skip if place == 'class' else '') +
                               '\nclass DemoTest:\n    ' + (skip if place == 'method' else '')
                               + '\n    # @Verifies("FIX-101")\n    def test_a(self): pass\n')
                    self.assertEqual(expected, self.coverage()[1][0][1])

    def test_a_python_type_is_as_good_as_its_own_best_test(self):
        self.write('.github/workflows/python.yml',
                   'on: {pull_request: }\njobs:\n  a:\n    runs-on: ubuntu-latest\n    steps:\n'
                   '      - run: python3 -m unittest discover -s tests\n')
        skipped = '    @unittest.skip("x")\n    def test_a(self): pass\n'
        mark = '# @Verifies("FIX-101")\n'
        for source, expected in (
                (f'{mark}class DemoTest:\n{skipped}', ('not-run', 'disabled')),
                (f'{mark}class DemoTest:\n{skipped}    def helper(self): pass\n',
                 ('not-run', 'disabled')),
                (f'{mark}class DemoTest:\n{skipped}\nclass OtherTest:\n    def test_b(self): pass\n',
                 ('not-run', 'disabled')),
                (f'{mark}class DemoTest:\n{skipped}    def test_b(self): pass\n',
                 ('default-lane', 'python.yml / a')),
                (f'class DemoTest:\n    def test_b(self): pass\n    {mark}{skipped}',
                 ('not-run', 'disabled')),
                (f'class DemoTest:\n    @unittest.skip("x")\n    def test_b(self): pass\n'
                 f'    {mark}    def test_c(self): pass\n', ('default-lane', 'python.yml / a'))):
            with self.subTest(source=source):
                self.write('tests/test_demo.py', source)
                self.assertEqual(expected, self.coverage()[1][0][1:])


# @Verifies("CONV-404")
class WaiverTest(RepositoryTestCase):

    def waive(self, *names, backlog='open', extra=''):
        entries = ''.join(f'\n  - id: {name}\n    issue: {ISSUE}' for name in names) or ' []'
        self.write('spec/waivers.yml', f'schema: 1\nbacklog: {backlog}\nwaivers:{entries}\n{extra}')

    def test_a_waived_requirement_stays_in_the_report_with_its_issue(self):
        self.waive('FIX-101')
        status, out, _ = self.run_main('check')
        self.assertEqual(0, status)
        self.assertIn(f'unmapped: FIX-101 (spec/FIX-fixture.md): MUST without a mapped test; '
                      f'waived by {ISSUE}', out)

    def test_an_unnecessary_waiver(self):
        self.chapter(requirement('FIX-101'), requirement('FIX-102', Level='SHOULD'))
        self.jvm_source(java_test(VERIFIED))
        for name in ('FIX-101', 'FIX-102', 'FIX-999'):
            with self.subTest(name=name):
                self.waive(name)
                self.assertEqual(['invalid-waiver'], self.rules())

    def test_invalid_entries(self):
        for text in ('- id: FIX-101', f'- issue: {ISSUE}', '- FIX-101',
                     f'- {{id: FIX-101, issue: "{ISSUE}", note: x}}',
                     '- {id: FIX-101, issue: "https://github.com/other/repository/issues/1"}',
                     '- {id: FIX-101, issue: "https://github.com/sirixdb/sirix/pull/1"}',
                     '- {id: FIX-101, issue: "#1359"}', '- {id: FIX-101, issue: 1359}',
                     f'- {{id: FIX-101, issue: "{ISSUE}"}}\n  - {{id: FIX-101, issue: "{ISSUE}"}}'):
            with self.subTest(text=text):
                self.write('spec/waivers.yml', f'schema: 1\nbacklog: open\nwaivers:\n  {text}\n')
                self.assertEqual(['invalid-waiver'], self.rules())

    def test_an_invalid_document(self):
        for text in ('', '[]', 'schema: 2\nbacklog: open\nwaivers: []\n',
                     'schema: true\nbacklog: open\nwaivers: []\n',
                     'backlog: open\nwaivers: []\n', 'schema: 1\nwaivers: []\n',
                     'schema: 1\nbacklog: later\nwaivers: []\n', 'schema: 1\nbacklog: open\n',
                     'schema: 1\nbacklog: open\nwaivers: {}\n',
                     'schema: 1\nbacklog: open\nwaivers: []\nexempt: all\n'):
            with self.subTest(text=text):
                self.write('spec/waivers.yml', text)
                self.assertEqual(['invalid-waiver'], self.rules())

    def test_a_waiver_defect_is_located_and_explained(self):
        entry = f'  - {{id: FIX-101, issue: "{ISSUE}"}}\n'
        self.chapter(requirement('FIX-101'), requirement('FIX-102'))
        self.jvm_source(java_test(VERIFIED))
        cases = (
            ('schema: 1\n', 1, 'needs exactly the keys schema, backlog and waivers'),
            ('schema: 2\nbacklog: open\nwaivers: []\n', 1, 'schema must be 1'),
            ('schema: 1\nbacklog: x\nwaivers: []\n', 1, 'backlog must be open or closed'),
            ('schema: 1\nbacklog: open\nwaivers: 1\n', 1, 'waivers must be a list'),
            ('schema: 1\nbacklog: open\nwaivers:\n  - 1\n', 1,
             'an entry needs exactly the fields id and issue: 1'),
            ('schema: 1\nbacklog: open\nwaivers:\n' + entry, 4,
             'FIX-101 has a mapped test; delete its waiver'),
            ('schema: 1\nbacklog: open\nwaivers:\n' + entry.replace('101', '102')
             + entry.replace('101', '103'), 5, 'FIX-103 is not a requirement of level MUST'),
            ('schema: 1\nbacklog: open\nwaivers:\n  - {id: FIX-102, issue: x}\n', 4,
             'FIX-102 must link the issue of this repository that closes it'))
        for text, line, message in cases:
            with self.subTest(message=message):
                self.write('spec/waivers.yml', text)
                self.assertEqual([{'file': 'spec/waivers.yml', 'line': line,
                                   'rule': 'invalid-waiver', 'message': message}],
                                 self.analyze()['defects'])
        (self.root / 'spec/waivers.yml').unlink()
        self.assertEqual([{'file': 'spec/waivers.yml', 'line': 1, 'rule': 'invalid-waiver',
                           'message': 'the file does not exist'}], self.analyze()['defects'])

    def test_every_invalid_entry_is_named(self):
        self.write('spec/waivers.yml', 'schema: 1\nbacklog: open\nwaivers:\n  - 1\n  - {id: FIX-9}\n'
                                       '  - {id: FIX-102, issue: x}\n')
        self.assertEqual(3, len(self.analyze()['defects']))

    def test_an_added_waiver_is_located_and_explained(self):
        self.chapter(requirement('FIX-101'), requirement('FIX-102'))
        self.waive('FIX-101', backlog='closed')
        base = self.commit()
        self.waive('FIX-101', 'FIX-102', backlog='open')
        self.assertEqual(
            [(2, 'a closed backlog cannot be reopened'), (6, 'FIX-102 is new, and the file may only shrink')],
            [(defect['line'], defect['message']) for defect in self.analyze(base=base)['defects']])

    def test_the_file_may_only_shrink_once_the_backlog_is_closed(self):
        self.chapter(*(requirement(f'FIX-10{index}') for index in range(1, 4)))
        self.waive('FIX-101', 'FIX-102', backlog='closed')
        base = self.commit()
        self.assertEqual([], self.defects(base=base))
        self.waive('FIX-102', backlog='closed')
        self.assertEqual([], self.defects(base=base))
        self.waive('FIX-101', 'FIX-102', 'FIX-103', backlog='closed')
        self.assertEqual(['added-waiver'], self.rules(base=base))
        self.waive('FIX-101', 'FIX-103', backlog='closed')
        self.assertEqual(['added-waiver'], self.rules(base=base))
        self.waive('FIX-101', 'FIX-102', backlog='open')
        self.assertEqual(['added-waiver'], self.rules(base=base))
        (self.root / 'spec/waivers.yml').unlink()
        self.assertEqual(['invalid-waiver'], self.rules(base=base))

    def test_the_backlog_can_be_entered_and_closed_while_it_is_open(self):
        base = self.commit()
        self.waive('FIX-101', backlog='open')
        self.assertEqual([], self.defects(base=base))
        self.waive('FIX-101', backlog='closed')
        self.assertEqual([], self.defects(base=base))

    def test_growth_is_judged_against_the_merge_base(self):
        self.chapter(requirement('FIX-101'), requirement('FIX-102'))
        self.waive('FIX-101', 'FIX-102', backlog='closed')
        self.commit()
        self.git('checkout', '-q', '-b', 'topic')
        self.git('checkout', '-q', 'main')
        self.waive('FIX-101', backlog='closed')
        base = self.commit()
        self.git('checkout', '-q', 'topic')
        self.assertEqual([], self.defects(base=base))

    def test_the_first_file_has_no_base(self):
        (self.root / 'spec/waivers.yml').unlink()
        base = self.commit()
        self.waive('FIX-101', backlog='closed')
        self.assertEqual([], self.defects(base=base))

    def test_the_repositorys_code_owners_cover_the_specification(self):
        lines = (REPOSITORY / '.github/CODEOWNERS').read_text().splitlines()
        rules = [line.split() for line in lines if line.strip() and not line.startswith('#')]
        # The last matching pattern decides; `/spec/` matches everything below the directory.
        owners = [rule[1:] for rule in rules if rule[0] in ('*', '/spec/', 'spec/')][-1]
        self.assertTrue(owners and all(owner.startswith('@') for owner in owners))


# @Verifies("CONV-405")
class BlockingTest(RepositoryTestCase):

    def test_an_unmapped_must_fails_only_the_blocking_check(self):
        self.write('spec/waivers.yml', 'schema: 1\nbacklog: closed\nwaivers: []\n')
        self.assertEqual(0, self.run_main('check')[0])
        self.assertEqual(1, self.run_main('check', '--blocking')[0])

    def test_the_blocking_check_says_why_it_fails_beside_the_report(self):
        out = self.run_main('check', '--blocking')[1].splitlines()
        self.assertEqual(['blocking: FIX-101 is an unmapped MUST without a waiver',
                          'blocking: the backlog of spec/waivers.yml is open'],
                         [line for line in out if line.startswith('blocking: ')])
        self.assertEqual(1, sum(line.startswith('unmapped: ') for line in out))
        self.assertNotIn('blocking: ', self.run_main('check')[1])

    def test_a_waived_backlog_passes_the_blocking_check(self):
        text = f'schema: 1\nbacklog: BACKLOG\nwaivers:\n  - id: FIX-101\n    issue: {ISSUE}\n'
        self.write('spec/waivers.yml', text.replace('BACKLOG', 'closed'))
        self.assertEqual(0, self.run_main('check', '--blocking')[0])
        self.write('spec/waivers.yml', text.replace('BACKLOG', 'open'))
        status, out, _ = self.run_main('check', '--blocking')
        self.assertEqual(1, status)
        self.assertIn('backlog', out)

    def test_a_partial_requirement_does_not_block(self):
        self.write('spec/waivers.yml', 'schema: 1\nbacklog: closed\nwaivers: []\n')
        self.jvm_source(java_test('  @Disabled\n' + VERIFIED))
        self.assertEqual(0, self.run_main('check', '--blocking')[0])

    def test_a_defect_fails_both(self):
        self.write('spec/waivers.yml', 'schema: 1\nbacklog: closed\nwaivers: []\n')
        self.jvm_source(java_test(VERIFIED))
        self.assertEqual(0, self.run_main('check', '--blocking')[0])
        self.write('docs/GUIDE.md', 'FIX-404\n')
        self.assertEqual(1, self.run_main('check')[0])
        self.assertEqual(1, self.run_main('check', '--blocking')[0])


# @Verifies("CONV-406")
class SelectionTest(RepositoryTestCase):

    def setUp(self):
        super().setUp()
        self.source = self.write('bundles/demo/src/main/java/demo/Demo.java',
                                 'package demo;\npublic class Demo {}\nclass Beside {}\n')
        self.chapter(requirement('FIX-101', Code=f'[Demo.java](../{self.source})'),
                     requirement('FIX-102'))
        self.jvm_source(java_test(VERIFIED))
        self.base = self.commit()

    def select(self):
        target = self.output / 'requirement-tests.json'
        self.output.mkdir(exist_ok=True)
        status, _, err = self.run_main('select', '--base-sha', self.base, '--output', str(target))
        self.assertEqual((0, ''), (status, err))
        return json.loads(target.read_text())

    def edit(self, line='// edited\n'):
        path = self.root / self.source
        path.write_text(path.read_text() + line)

    def test_nothing_changed(self):
        self.assertEqual({}, self.select())

    def test_the_tests_of_a_linked_requirement(self):
        self.edit()
        self.assertEqual({'demo.Demo': ['demo.SampleTest'], 'demo.Beside': ['demo.SampleTest']},
                         self.select())

    def test_the_tests_of_a_requirement_the_source_names(self):
        self.jvm_source(java_test(VERIFIED.replace('101', '102'), name='TaggedTest'),
                         name='TaggedTest')
        self.edit('// spec: FIX-102\n')
        self.assertEqual(['demo.SampleTest', 'demo.TaggedTest'], self.select()['demo.Demo'])

    def test_every_changed_source_is_judged(self):
        self.write('bundles/demo/src/main/java/demo/Alone.java', 'package demo;\nclass Alone {}\n')
        kotlin = self.write('bundles/demo/src/main/kotlin/demo/Tools.kt',
                            '// spec: FIX-101\npackage demo\n\nfun tool() = 1\n')
        self.write('bundles/demo/src/main/resources/demo/data.txt', 'x\n')
        self.edit()
        self.assertEqual(['demo.Beside', 'demo.Demo', 'demo.ToolsKt'], list(self.select()))
        self.assertTrue((self.root / kotlin).is_file())

    def test_a_test_for_another_system_is_not_selected(self):
        self.jvm_source(java_test('  @EnabledOnOs(OS.MAC)\n' + VERIFIED))
        self.edit()
        self.assertEqual({}, self.select())
        self.jvm_source(java_test('  @EnabledOnOs(OS.LINUX)\n' + VERIFIED))
        self.assertEqual(['demo.SampleTest'], self.select()['demo.Demo'])

    def test_the_build_scripts_defaults_and_tags_count(self):
        self.jvm_source(java_test(
            '  @Tag("slow")\n  @EnabledIfSystemProperty(named = "a", matches = "b")\n' + VERIFIED))
        self.edit()
        self.write('bundles/demo/build.gradle', "test { systemProperty 'a', 'b' }\n")
        self.assertEqual(['demo.SampleTest'], self.select()['demo.Demo'])
        self.write('bundles/demo/build.gradle', "test {\n  systemProperty 'a', 'b'\n"
                   "  useJUnitPlatform { excludeTags 'slow' }\n}\n")
        self.assertEqual({}, self.select())

    def test_an_exclusion_behind_a_project_property_does_not_count(self):
        self.jvm_source(java_test('  @Tag("slow")\n' + VERIFIED))
        self.edit()
        self.write('bundles/demo/build.gradle', "test { useJUnitPlatform {\n"
                   "  if (project.hasProperty('light')) { excludeTags 'slow' }\n} }\n")
        self.assertEqual(['demo.SampleTest'], self.select()['demo.Demo'])

    def test_the_command_says_what_it_derived(self):
        self.edit()
        self.output.mkdir()
        _, out, _ = self.run_main('select', '--base-sha', self.base,
                                  '--output', str(self.output / 'tests.json'))
        self.assertEqual(['demo.Beside: demo.SampleTest', 'demo.Demo: demo.SampleTest',
                          '2 changed main classes have requirement-derived tests'], out.splitlines())

    def test_a_nested_test_selects_its_top_level_class_once(self):
        self.jvm_source(java_test(f'  @Nested class Inner {{\n{VERIFIED}  }}\n{VERIFIED}'))
        self.edit()
        self.assertEqual(['demo.SampleTest'], self.select()['demo.Demo'])

    def test_only_unconditional_tests_of_the_standard_task(self):
        build = self.root / 'bundles/demo/build.gradle'
        for name, body, script in (
                ('disabled', '  @Disabled\n' + VERIFIED, ''),
                ('opt-in', '  @EnabledIfSystemProperty(named = "a", matches = "b")\n' + VERIFIED, ''),
                ('environment',
                 '  @EnabledIfEnvironmentVariable(named = "A", matches = "b")\n' + VERIFIED, ''),
                ('isolated', VERIFIED,
                 "tasks.register('aTest', Test) { filter { includeTestsMatching 'demo.SampleTest' } }\n"
                 "test { exclude 'demo/SampleTest*.class'\n dependsOn 'aTest' }\n")):
            with self.subTest(name=name):
                self.jvm_source(java_test(body))
                build.write_text(script or 'test { useJUnitPlatform() }\n')
                self.edit()
                self.assertEqual({}, self.select())

    def test_a_property_one_lane_supplies_is_still_a_condition(self):
        self.write('.github/workflows/ci.yml',
                   'on: {pull_request: }\njobs:\n  a:\n    runs-on: ubuntu-latest\n    steps:\n'
                   '      - run: ./gradlew :demo:test -Da=b\n')
        self.jvm_source(java_test('  @EnabledIfSystemProperty(named = "a", matches = "b")\n'
                                   + VERIFIED))
        self.edit()
        self.assertEqual('default-lane', self.coverage()[0])
        self.assertEqual({}, self.select())

    def test_a_test_of_another_module_is_not_selected(self):
        self.write('settings.gradle', (self.root / 'settings.gradle').read_text()
                   + "include(':other')\nproject(':other').projectDir = file('bundles/other')\n")
        self.write('bundles/other/build.gradle', 'test {}\n')
        self.write('.github/workflows/ci.yml',
                   'on: {pull_request: }\njobs:\n  a:\n    runs-on: ubuntu-latest\n    steps:\n'
                   '      - run: ./gradlew test\n')
        (self.root / 'bundles/demo/src/test/java/demo/SampleTest.java').unlink()
        self.write('bundles/other/src/test/java/demo/SampleTest.java', java_test(VERIFIED))
        self.edit()
        self.assertEqual('default-lane', self.coverage()[0])
        self.assertEqual({}, self.select())

    def test_a_changed_test_or_document_derives_nothing(self):
        self.jvm_source(java_test(VERIFIED + '  // edited\n'))
        self.write('docs/GUIDE.md', 'FIX-101\n')
        self.git('add', '-A')
        self.assertEqual({}, self.select())
        self.jvm_source('package demo;\n// spec: FIX-101\nclass Helper {}\n', name='Helper')
        self.assertEqual({}, self.select())

    def test_a_name_the_lane_refuses_is_left_out_of_the_derivation(self):
        self.jvm_source('package demo\n\n@Test\n@Verifies("FIX-101")\nfun holds() {}\n',
                        name='LooseTest', language='kotlin')
        self.jvm_source('package demo\n\n@Verifies("FIX-101")\nclass `a weird name` {\n'
                        '  @Test fun holds() {}\n}\n', name='OddTest', language='kotlin')
        self.edit()
        self.assertEqual({'demo.Beside': ['demo.SampleTest'], 'demo.Demo': ['demo.SampleTest']},
                         self.select())
        self.assertEqual({'demo.Beside': ('demo.SampleTest',), 'demo.Demo': ('demo.SampleTest',)},
                         spec_trace.load_pr_mutation().add_requirement_tests({}, self.output))

    def test_a_changed_resource_derives_nothing(self):
        path = self.write('bundles/demo/src/main/resources/demo.json', '{}\n')
        self.chapter(requirement('FIX-101', Code=f'[demo.json](../{path})'))
        self.assertEqual({}, self.select())

    def test_a_deleted_source_derives_nothing(self):
        (self.root / self.source).unlink()
        self.assertEqual({}, self.select())


# @Verifies("CONV-402")
class FailClosedTest(RepositoryTestCase):

    def refused(self, *arguments):
        status, _, err = self.run_main(*(arguments or ('check',)))
        self.assertEqual(2, status)
        return err

    def test_unreadable_yaml(self):
        for path in ('.github/workflows/ci.yml', 'spec/waivers.yml'):
            with self.subTest(path=path):
                original = (self.root / path).read_text()
                self.write(path, 'on: [unclosed\n')
                self.assertIn(path, self.refused())
                self.write(path, original)

    def test_a_workflow_of_another_shape(self):
        for text in ('- a\n', 'jobs: {}\n', 'on: push\n', 'on: push\njobs: []\n',
                     'on: push\njobs: {a: {steps: {}}}\n', 'on: push\njobs: {a: []}\n'):
            with self.subTest(text=text):
                self.write('.github/workflows/ci.yml', text)
                self.assertIn('.github/workflows/ci.yml', self.refused())

    def test_a_gradle_line_that_cannot_be_split(self):
        self.write('.github/workflows/ci.yml',
                   'on: push\njobs:\n  a:\n    runs-on: x\n    steps:\n'
                   '      - run: ./gradlew :demo:test "unclosed\n')
        self.assertIn('ci.yml', self.refused())

    def test_another_line_that_cannot_be_split_is_no_matter(self):
        self.write('.github/workflows/ci.yml',
                   "on: push\njobs:\n  a:\n    runs-on: x\n    steps:\n"
                   "      - run: |\n          echo it's fine\n          ./gradlew :demo:test\n")
        self.jvm_source(java_test(VERIFIED))
        self.assertEqual('default-lane', self.coverage()[0])

    def test_a_base_git_does_not_know_is_named(self):
        self.commit()
        self.assertIn('git merge-base', self.refused('check', '--base-sha', '1' * 40))

    def test_a_base_that_is_no_commit_id(self):
        head = self.commit()
        for value in ('main', head[:12], '--output=x', '0' * 40, head.upper() + 'x', ''):
            with self.subTest(value=value):
                self.assertIn('--base-sha', self.refused('check', f'--base-sha={value}'))

    def test_a_source_that_is_not_utf_8(self):
        path = self.root / 'bundles/demo/src/test/java/demo/SampleTest.java'
        path.parent.mkdir(parents=True)
        path.write_bytes(b'class \xff {}')
        self.assertIn('SampleTest.java', self.refused())

    def test_a_python_test_that_does_not_parse(self):
        self.write('tests/test_demo.py', '# @Verifies("FIX-101")\ndef broken(:\n')
        self.assertIn('tests/test_demo.py', self.refused())

    def test_a_repository_without_a_chapter(self):
        (self.root / 'spec/FIX-fixture.md').unlink()
        self.assertIn('chapter', self.refused())

    def test_a_directory_that_is_no_repository(self):
        self.root = self.root.parent
        self.refused()


# @Verifies("CONV-402")
class CommandLineTest(RepositoryTestCase):

    def test_the_report_does_not_depend_on_the_file_system_order(self):
        for name in ('B', 'A', 'C'):
            self.jvm_source(java_test(VERIFIED.replace('101', '40' + str(ord(name) % 10)),
                                       name=name + 'Test'), name=name + 'Test')
        self.chapter(requirement('TWO-101'), name='TWO-second.md')
        first = self.run_main('check')
        files = [self.root / f'bundles/demo/src/test/java/demo/{name}Test.java' for name in 'BAC']
        for path in files:
            text = path.read_text()
            path.unlink()
            path.write_text(text)
        self.assertEqual(first, self.run_main('check'))
        defects = [line for line in first[1].splitlines() if line.startswith('defect: ')]
        self.assertEqual(sorted(defects), defects)

    def test_output_files(self):
        self.write('docs/GUIDE.md', 'FIX-404\n')
        self.assertEqual(1, self.run_main('check', '--output', str(self.output))[0])
        report = json.loads((self.output / 'report.json').read_text())
        self.assertEqual(['FIX-101'], [record['id'] for record in report['requirements']])
        self.assertEqual(['dangling-citation'], [defect['rule'] for defect in report['defects']])
        for name in ('report.md', 'summary.md'):
            text = (self.output / name).read_text()
            self.assertIn('FIX-101', text)
            self.assertIn('FIX-404', text)

    def test_a_missing_command_or_option_is_refused(self):
        for arguments, named in (([], 'command'), (['select', '--output', 'a'], '--base-sha'),
                                 (['select', '--base-sha', 'a'], '--output')):
            with self.subTest(arguments=arguments), \
                    contextlib.redirect_stderr(io.StringIO()) as err:
                with self.assertRaises(SystemExit) as refused:
                    spec_trace.main(arguments)
                self.assertEqual(2, refused.exception.code)
                self.assertIn(named, err.getvalue())

    def test_the_output_directory_may_exist_or_not(self):
        nested = self.output / 'a/b'
        for _ in range(2):
            self.assertEqual(0, self.run_main('check', '--output', str(nested))[0])
        self.assertTrue((nested / 'report.json').is_file())

    def test_untracked_files_are_read_and_ignored_ones_are_not(self):
        self.write('.gitignore', 'build/\n')
        self.write('bundles/demo/build/GUIDE.md', 'FIX-404\n')
        self.assertEqual([], self.defects())
        self.write('docs/GUIDE.md', 'FIX-404\n')
        self.assertEqual(['dangling-citation'], self.rules())

    def test_html_in_a_message_is_escaped(self):
        self.chapter(requirement('FIX-101', title='A <b>bold</b> title', Status='<i>odd</i>'))
        self.run_main('check', '--output', str(self.output))
        self.assertNotIn('<i>', (self.output / 'summary.md').read_text())


# @Verifies("CONV-402")
class ProgramTest(RepositoryTestCase):

    def test_the_program_reads_the_repository_it_is_installed_in(self):
        self.write('spec/tools/spec_trace.py', (REPOSITORY / 'spec/tools/spec_trace.py').read_text())
        completed = subprocess.run(
            [sys.executable, '-B', str(self.root / 'spec/tools/spec_trace.py'), 'check'],
            cwd=self.output.parent, capture_output=True, text=True)
        self.assertEqual((0, ''), (completed.returncode, completed.stderr))
        self.assertIn('unmapped: FIX-101 (spec/FIX-fixture.md)', completed.stdout)


class WorkflowTest(unittest.TestCase):
    """What the repository's own workflow promises."""

    def setUp(self):
        # BaseLoader keeps the trigger key "on" a string.
        self.jobs = yaml.load((REPOSITORY / GRADLE_WORKFLOW).read_text(),
                              Loader=yaml.BaseLoader)['jobs']

    # @Verifies("CONV-405")
    def test_one_variable_switches_from_report_only_to_blocking(self):
        job = self.jobs['SpecTrace']
        self.assertNotIn('if', job)
        self.assertNotIn('continue-on-error', job)
        step, = [step for step in job['steps'] if 'spec_trace.py check' in step.get('run', '')]
        self.assertEqual("${{ vars.SPEC_TRACE_BLOCKING != 'true' }}", step['continue-on-error'])
        self.assertEqual("${{ vars.SPEC_TRACE_BLOCKING }}", step['env']['BLOCKING'])
        self.assertIn('--blocking', step['run'])

    # @Verifies("CONV-406")
    def test_both_mutation_jobs_derive_tests_before_they_run_pit(self):
        for name in ('MutationTesting', 'MutationTestingRest'):
            with self.subTest(job=name):
                steps = self.jobs[name]['steps']
                runs = [step.get('run', '') for step in steps]
                analysis, = [index for index, run in enumerate(runs) if 'pr_mutation.py run' in run]
                derive, = [index for index, run in enumerate(runs) if 'spec_trace.py select' in run]
                self.assertLess(derive, analysis)
                output = re.search(r'pr_mutation\.py run .*--output "([^"]+)"', runs[analysis], re.S)[1]
                self.assertIn(f'--output "{output}/requirement-tests.json"', runs[derive])
                self.assertEqual('true', steps[derive]['continue-on-error'])


if __name__ == '__main__':
    unittest.main()
