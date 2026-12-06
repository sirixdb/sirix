"""Behavioural contracts of the evidence manifest check, one class per clause of CONV-307.

The requirement text is CONV-307 in spec/CONV-conventions.md; `FailBeforeEntryTest` covers the
part of CONV-308 the check judges. Every test builds its own git repository, so no test depends on
the history of this one.
"""
import contextlib
import gc
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from evidence_fixture import (Repository, command_entry, evidence, fail_before_entry,
                              ledger_entry, run_main)

PYTHON = sys.executable


class RepositoryTest(unittest.TestCase):
    def setUp(self):
        self.repository = Repository()
        self.addCleanup(self.repository.close)
        # Each test has its own state home, so the operator's ledger directory is never read.
        self.state_home = Path(tempfile.mkdtemp(prefix='evidence-state-'))
        self.addCleanup(shutil.rmtree, str(self.state_home), True)
        self.state = self.state_home / 'sirix-bench'
        self.state.mkdir()
        environment = patch.dict(os.environ, {evidence.STATE_VARIABLE: str(self.state_home)})
        environment.start()
        self.addCleanup(environment.stop)
        self.repository.write('README.md', 'fixture\n')
        self.repository.write('core/src/main/java/a/B.java', 'class B { int x = 1; }\n')
        self.base = self.repository.commit('base')

    def check(self, *arguments):
        return run_main(evidence, self.repository.root, 'check', *arguments)

    def check_manifest(self, name='change.json', *arguments):
        return self.check('--base-sha', self.base, *arguments)


class ManifestFormatTest(unittest.TestCase):
    """CONV-307 'The manifest': the shape every manifest and entry must have."""

    COMMIT = 'a' * 40

    def parse(self, manifest):
        return evidence.parse_manifest(json.dumps(manifest).encode('utf-8'), 'm.json')

    def test_each_kind_with_its_fields_is_accepted(self):
        entries = [command_entry(self.COMMIT), ledger_entry(self.COMMIT),
                   fail_before_entry(self.COMMIT, 'b' * 40)]
        parsed = self.parse({'schema': 1, 'entries': entries})
        self.assertEqual(['unit', 'gate', 'fail-before-x'],
                         [entry['id'] for entry in parsed['entries']])

    def test_a_field_the_kind_does_not_name_is_refused(self):
        entry = command_entry(self.COMMIT)
        entry['exit_code'] = 0
        with self.assertRaisesRegex(evidence.EvidenceError, 'exit_code'):
            self.parse({'schema': 1, 'entries': [entry]})

    def test_a_missing_field_is_refused(self):
        entry = ledger_entry(self.COMMIT)
        del entry['arm']
        with self.assertRaisesRegex(evidence.EvidenceError, 'missing field.*arm'):
            self.parse({'schema': 1, 'entries': [entry]})

    def test_an_unknown_kind_and_an_unknown_schema_are_refused(self):
        entry = command_entry(self.COMMIT)
        entry['kind'] = 'timing'
        with self.assertRaisesRegex(evidence.EvidenceError, 'unknown kind'):
            self.parse({'schema': 1, 'entries': [entry]})
        with self.assertRaisesRegex(evidence.EvidenceError, 'unknown schema'):
            self.parse({'schema': 2, 'entries': [command_entry(self.COMMIT)]})

    def test_a_duplicate_id_is_refused(self):
        with self.assertRaisesRegex(evidence.EvidenceError, 'appears twice'):
            self.parse({'schema': 1, 'entries': [command_entry(self.COMMIT),
                                                 command_entry(self.COMMIT)]})

    def test_an_abbreviated_or_uppercase_commit_is_refused(self):
        for commit in ('a' * 12, 'A' * 40, 'g' * 40):
            with self.subTest(commit=commit), \
                    self.assertRaisesRegex(evidence.EvidenceError, 'commit must be'):
                self.parse({'schema': 1, 'entries': [command_entry(commit)]})

    def test_field_types_are_checked_per_kind(self):
        cases = [
            (dict(command_entry(self.COMMIT), argv=[]), 'argv'),
            (dict(command_entry(self.COMMIT), argv=['x', 1]), 'argv'),
            (dict(command_entry(self.COMMIT), exit=True), 'exit'),
            (dict(command_entry(self.COMMIT), exit='0'), 'exit'),
            (dict(command_entry(self.COMMIT), rerun=1), 'rerun'),
            (dict(ledger_entry(self.COMMIT), run='20261123-0123abcd'), 'run'),
            (dict(ledger_entry(self.COMMIT), arm='other'), 'arm'),
            (fail_before_entry(self.COMMIT, 'B' * 40), 'base'),
            (fail_before_entry(self.COMMIT, 'b' * 40, task=''), 'task'),
            (fail_before_entry(self.COMMIT, 'b' * 40, filter=7), 'filter'),
            (fail_before_entry(self.COMMIT, 'b' * 40, verdict='maybe'), 'verdict'),
            (fail_before_entry(self.COMMIT, 'b' * 40, head_exit='0'), 'head_exit'),
            (fail_before_entry(self.COMMIT, 'b' * 40, base_failed=-1), 'base_failed'),
            (fail_before_entry(self.COMMIT, 'b' * 40, head_tests=True), 'head_tests'),
        ]
        for entry, field in cases:
            with self.subTest(field=field, entry=entry), \
                    self.assertRaisesRegex(evidence.EvidenceError, field):
                self.parse({'schema': 1, 'entries': [entry]})

    def test_a_refusal_names_the_manifest_the_entry_and_the_cause(self):
        cases = [
            ({'schema': 1, 'entries': [dict(command_entry(self.COMMIT), exit='0')]},
             'm.json:unit: exit must be an integer'),
            ({'schema': 1, 'entries': [dict(command_entry(self.COMMIT), extra=1)]},
             'm.json:unit: field(s) extra are not part of a command entry'),
            ({'schema': 1, 'entries': [dict(command_entry(self.COMMIT), commit='a')]},
             'm.json:unit: commit must be'),
            ({'schema': 1, 'entries': []}, 'm.json: entries must be a non-empty list'),
            ({'schema': 1}, 'm.json must be an object with exactly'),
        ]
        for manifest, message in cases:
            with self.subTest(message=message):
                with self.assertRaises(evidence.EvidenceError) as raised:
                    self.parse(manifest)
                self.assertIn(message, str(raised.exception))

    def test_null_statuses_and_counts_are_allowed_for_an_arm_that_did_not_run(self):
        entry = fail_before_entry(self.COMMIT, 'b' * 40, verdict='fails-at-head', base_exit=None,
                                  base_tests=None, base_failed=None)
        self.assertEqual('fails-at-head', self.parse(
            {'schema': 1, 'entries': [entry]})['entries'][0]['verdict'])

    def test_the_top_level_shape_is_exact(self):
        for manifest in ({'schema': 1}, {'schema': 1, 'entries': []},
                         {'schema': 1, 'entries': [command_entry(self.COMMIT)], 'note': 'x'},
                         [command_entry(self.COMMIT)], {'schema': True, 'entries': [
                             command_entry(self.COMMIT)]}):
            with self.subTest(manifest=manifest), self.assertRaises(evidence.EvidenceError):
                self.parse(manifest)

    def test_an_entry_that_is_not_an_object_is_refused(self):
        with self.assertRaisesRegex(evidence.EvidenceError, 'every entry must be an object'):
            self.parse({'schema': 1, 'entries': [['unit']]})

    def test_an_entry_id_must_be_a_lowercase_name(self):
        for name in ('Unit', '-unit', 'unit test', ''):
            with self.subTest(name=name), self.assertRaisesRegex(evidence.EvidenceError, 'id'):
                self.parse({'schema': 1, 'entries': [command_entry(self.COMMIT, name=name)]})

    def test_manifest_file_names(self):
        self.assertTrue(evidence.manifest_file_name_ok('hot-leaf.fix.json'))
        for name in ('1234.json', 'Hot.json', 'hot.txt', '.json', '-a.json'):
            with self.subTest(name=name):
                self.assertFalse(evidence.manifest_file_name_ok(name))


class FreshnessTest(RepositoryTest):
    """CONV-307 'Freshness': fresh at the head or across neutral paths only, stale otherwise."""

    def test_an_entry_produced_on_the_head_is_fresh(self):
        evidence_commit = self.repository.commit('fix')
        self.repository.manifest('change.json', [command_entry(evidence_commit)])
        head = self.repository.commit('manifest')
        status, output = self.check('--base-sha', self.base)
        self.assertEqual(0, status, output)
        self.assertIn('change.json:unit: fresh (1 neutral path(s)', output)
        self.assertIn('every evidence entry holds for %s' % head, output)

    def test_a_manifest_naming_the_head_itself_is_fresh(self):
        self.repository.manifest('change.json', [command_entry(self.base)])
        status, output = self.check('--manifest',
                                    str(self.repository.root / '.github/evidence/change.json'))
        self.assertEqual(0, status, output)
        self.assertIn('change.json:unit: fresh (the head)', output)

    def test_a_code_change_after_the_evidence_makes_it_stale(self):
        evidence_commit = self.repository.head()
        self.repository.write('core/src/main/java/a/B.java', 'class B { int x = 2; }\n')
        self.repository.manifest('change.json', [command_entry(evidence_commit)])
        self.repository.commit('auto-fix')
        status, output = self.check('--base-sha', self.base)
        self.assertEqual(1, status, output)
        self.assertIn('stale: 1 path(s) changed since %s: core/src/main/java/a/B.java'
                      % evidence_commit, output)

    def test_every_stale_path_is_named_and_neutral_ones_are_not(self):
        evidence_commit = self.repository.head()
        self.repository.write('build.gradle', 'apply plugin: "java"\n')
        self.repository.write('core/src/test/resources/data.json', '{}\n')
        self.repository.write('docs/notes.md', 'notes\n')
        self.repository.manifest('change.json', [command_entry(evidence_commit)])
        self.repository.commit('mixed')
        status, output = self.check('--base-sha', self.base)
        self.assertEqual(1, status, output)
        self.assertIn('stale: 2 path(s)', output)
        self.assertIn('build.gradle', output)
        self.assertIn('core/src/test/resources/data.json', output)
        self.assertNotIn('docs/notes.md', output)

    def test_a_rename_counts_both_paths(self):
        evidence_commit = self.repository.head()
        self.repository.git('mv', 'core/src/main/java/a/B.java', 'core/src/main/java/a/C.java')
        self.repository.manifest('change.json', [command_entry(evidence_commit)])
        self.repository.commit('rename')
        status, output = self.check('--base-sha', self.base)
        self.assertEqual(1, status, output)
        self.assertIn('core/src/main/java/a/B.java', output)
        self.assertIn('core/src/main/java/a/C.java', output)

    def test_the_head_option_judges_another_commit_than_the_checkout(self):
        evidence_commit = self.repository.head()
        self.repository.manifest('change.json', [command_entry(evidence_commit)])
        head = self.repository.commit('manifest')
        self.repository.write('core/src/main/java/a/B.java', 'class B { int x = 3; }\n')
        self.repository.commit('later')
        status, output = self.check('--base-sha', self.base, '--head', head)
        self.assertEqual(0, status, output)


class NeutralChangeTest(RepositoryTest):
    """CONV-307 rules 1 and 2: the neutral directories and Markdown outside source trees."""

    def neutral(self, path, before='a\n', after='b\n'):
        self.repository.write(path, before)
        older = self.repository.commit('before')
        self.repository.write(path, after)
        newer = self.repository.commit('after')
        return evidence.neutral_path(self.repository.root, path, older, newer)

    def test_the_neutral_directories(self):
        for path in ('.github/evidence/x.json', 'docs/a/b.txt', 'changelog.d/fix.md',
                     'docs/lessons.d/x.md'):
            with self.subTest(path=path):
                self.assertTrue(self.neutral(path))

    def test_markdown_outside_source_trees(self):
        self.assertTrue(self.neutral('spec/CONV-conventions.md'))
        self.assertTrue(self.neutral('bundles/x/README.md'))

    def test_markdown_inside_a_source_tree_is_not_neutral(self):
        self.assertFalse(self.neutral('core/src/test/java/a/README.md'))

    def test_a_directory_that_only_resembles_a_neutral_one_is_not_neutral(self):
        for path in ('bundles/docs/x.txt', 'documentation/x.txt', 'changelog.txt',
                     '.github/evidence-old/x.json', 'core/src/test/resources/x.mdx'):
            with self.subTest(path=path):
                self.assertFalse(self.neutral(path))

    def test_build_scripts_resources_and_kotlin_are_not_neutral(self):
        for path in ('build.gradle', 'core/src/test/resources/fixture.txt', 'k/src/A.kt'):
            with self.subTest(path=path):
                self.assertFalse(self.neutral(path, '// a\nval x = 1\n', '// b\nval x = 1\n'))


class CommentOnlyTest(RepositoryTest):
    """CONV-307 rule 3: Java and Python files whose tokens without comments are unchanged."""

    def neutral(self, path, before, after, mode_after=False):
        self.repository.write(path, before)
        older = self.repository.commit('before')
        self.repository.write(path, after, executable=mode_after)
        newer = self.repository.commit('after')
        return evidence.neutral_path(self.repository.root, path, older, newer)

    def test_java_comment_and_whitespace_changes_are_neutral(self):
        before = 'class A {\n  // old\n  int f(int a) { return a + 1; }\n}\n'
        after = ('/** Javadoc. */\nclass A {\n  /* new\n     text */\n'
                 '  int f(int a) {\n    return a+1; // why\n  }\n}\n')
        self.assertTrue(self.neutral('a/src/main/java/A.java', before, after))

    def test_a_java_code_change_is_not_neutral(self):
        self.assertFalse(self.neutral('A.java', 'class A { int x = 1; }\n',
                                      'class A { int x = 2; }\n'))

    def test_a_change_inside_a_java_string_is_not_neutral(self):
        cases = [('String s = "a // b";', 'String s = "a // c";'),
                 ('String s = "/* a */";', 'String s = "/* b */";'),
                 ("char c = '/';", "char c = '*';"),
                 ('String s = "a\\"// b";', 'String s = "a\\"// c";'),
                 ('String s = """\n  // a\n  """;', 'String s = """\n  // b\n  """;')]
        for before, after in cases:
            with self.subTest(before=before):
                self.assertFalse(self.neutral('A.java', 'class A { %s }\n' % before,
                                              'class A { %s }\n' % after))

    def test_comment_markers_inside_strings_do_not_hide_code(self):
        before = 'class A { String s = "/*"; int x = 1; String t = "*/"; }\n'
        after = 'class A { String s = "/*"; int x = 2; String t = "*/"; }\n'
        self.assertFalse(self.neutral('A.java', before, after))

    def test_spacing_that_forms_another_operator_is_not_neutral(self):
        self.assertFalse(self.neutral('A.java', 'class A { int f(int a) { return a - -a; } }\n',
                                      'class A { int f(int a) { return a --a; } }\n'))
        self.assertFalse(self.neutral('A.java', 'class A { int f(int a) { return a -/**/-a; } }\n',
                                      'class A { int f(int a) { return a --a; } }\n'))
        self.assertTrue(self.neutral('A.java', 'class A { int f(int a) { return a -/**/-a; } }\n',
                                     'class A { int f(int a) { return a - -a; } }\n'))

    def test_a_unicode_escape_in_a_removed_comment_is_not_neutral(self):
        escape = '\\' + 'u000a'
        before = 'class A { int x = 1; }\n'
        after = 'class A { // note %s x = 2;\n int x = 1; }\n' % escape
        self.assertFalse(self.neutral('A.java', before, after))
        after_block = 'class A { /* %s */ int x = 1; }\n' % escape
        self.assertFalse(self.neutral('B.java', before, after_block))

    def test_an_unterminated_comment_or_literal_is_not_neutral(self):
        for broken in ('class A { /* open\n', 'class A { String s = "open\n}\n',
                       'class A { String s = """\n open }\n', "class A { char c = 'x\n}\n"):
            with self.subTest(broken=broken):
                self.assertFalse(self.neutral('A.java', 'class A { }\n', broken))

    def test_a_comment_change_beside_literals_of_every_kind_is_neutral(self):
        body = ('  String a = "x // not a comment";\n  String e = "";\n'
                '  String t = "tab\\t\\"quote\\"";\n  char c = \'\\\'\';\n  char d = \'"\';\n'
                '  String b = \"\"\"\n    text block "quoted" /* kept */\n    \"\"\";\n')
        before = 'class A {\n%s}\n' % body
        after = '// header\nclass A { /* note */\n%s} // tail\n' % body
        self.assertTrue(self.neutral('A.java', before, after))

    def test_a_whitespace_change_around_any_identifier_is_neutral(self):
        self.assertTrue(self.neutral('A.java', 'class Xa { int Xb = 1 ; }\n',
                                     'class Xa {\n  int Xb=1;\n}\n'))

    def test_a_source_ending_in_a_comment_or_a_word_without_a_newline(self):
        self.assertTrue(self.neutral('A.java', 'class A {}\n', 'class A {} // tail'))
        self.assertTrue(self.neutral('B.java', 'class B {} int', 'class B {} /* x */ int'))

    def test_a_string_literal_that_spans_a_line_is_not_neutral(self):
        self.assertFalse(self.neutral('A.java', 'class A { String s = "a\nb"; }\n',
                                      'class A { String s = "a\nb"; } // x\n'))

    def test_a_change_after_a_literal_is_still_seen(self):
        before = 'class A { String s = "a"; String t = "b"; int x = 1; }\n'
        after = 'class A { String s = "a"; String t = "b"; int x = 2; }\n'
        self.assertFalse(self.neutral('A.java', before, after))

    def test_a_python_comment_added_after_a_last_line_without_a_newline_is_neutral(self):
        self.assertTrue(self.neutral('x.py', 'x = 1', 'x = 1\n# done\n'))

    def test_python_comment_changes_are_neutral(self):
        before = 'def f(a):\n    return a + 1\n'
        after = '# header\ndef f(a):  # why\n    # more\n    return a + 1\n\n'
        self.assertTrue(self.neutral('tools/x.py', before, after))

    def test_a_python_docstring_is_not_a_comment(self):
        before = 'def f():\n    """Old."""\n    return 1\n'
        after = 'def f():\n    """New."""\n    return 1\n'
        self.assertFalse(self.neutral('x.py', before, after))

    def test_python_operator_spacing_that_changes_tokens_is_not_neutral(self):
        self.assertFalse(self.neutral('x.py', 'y = a * *b\n', 'y = a ** b\n'))
        self.assertFalse(self.neutral('x.py', 'def f():\n    return 1\n',
                                      'def f():\n        return 1\n'))

    def test_untokenizable_python_is_not_neutral(self):
        self.assertFalse(self.neutral('x.py', 'x = 1\n', 'x = (1\n'))
        self.assertFalse(self.neutral('y.py', 'x = 1\n', b'x = 1  # \xff\n'))

    def test_non_utf8_java_is_not_neutral(self):
        self.assertFalse(self.neutral('A.java', 'class A {}\n', b'class A {} // \xff\n'))

    def test_a_mode_change_or_a_new_or_deleted_file_is_not_neutral(self):
        self.assertFalse(self.neutral('x.py', 'x = 1\n', 'x = 1\n', mode_after=True))
        self.repository.write('N.java', 'class N {}\n')
        added = self.repository.commit('add')
        self.assertFalse(evidence.neutral_path(self.repository.root, 'N.java',
                                               self.base, added))
        self.repository.remove('N.java')
        removed = self.repository.commit('remove')
        self.assertFalse(evidence.neutral_path(self.repository.root, 'N.java',
                                               added, removed))

    def test_a_file_whose_name_begins_with_a_dash_or_holds_a_tab(self):
        for path in ('-A.java', 'dir/a\tb.java'):
            with self.subTest(path=path):
                self.assertTrue(self.neutral(path, 'class A {}\n', '/** x */\nclass A {}\n'))

    def test_a_symbolic_link_whose_target_changes_only_in_spacing_is_not_neutral(self):
        os.symlink('A.java', str(self.repository.root / 'L.java'))
        older = self.repository.commit('link')
        self.repository.remove('L.java')
        os.symlink('A.java ', str(self.repository.root / 'L.java'))
        newer = self.repository.commit('relink')
        self.assertFalse(evidence.neutral_path(self.repository.root, 'L.java', older, newer))

    def test_a_symbolic_link_is_not_neutral(self):
        self.repository.write('L.java', 'class L {}\n')
        older = self.repository.commit('file')
        self.repository.remove('L.java')
        os.symlink('A.java', str(self.repository.root / 'L.java'))
        newer = self.repository.commit('link')
        self.assertFalse(evidence.neutral_path(self.repository.root, 'L.java', older, newer))

    def test_a_comment_only_change_keeps_the_evidence_fresh_end_to_end(self):
        evidence_commit = self.repository.head()
        self.repository.write('core/src/main/java/a/B.java',
                              '/** Says why. */\nclass B { int x = 1; }\n')
        self.repository.manifest('change.json', [command_entry(evidence_commit)])
        self.repository.commit('comment')
        status, output = self.check('--base-sha', self.base)
        self.assertEqual(0, status, output)
        self.assertIn('fresh (2 neutral path(s) since %s)' % evidence_commit, output)


class ScopeTest(RepositoryTest):
    """CONV-307 'Scope': only the manifests the change adds or modifies are judged."""

    def test_a_change_without_a_manifest_passes_and_says_so(self):
        self.repository.write('core/src/main/java/a/B.java', 'class B { int x = 5; }\n')
        self.repository.commit('fix')
        status, output = self.check('--base-sha', self.base)
        self.assertEqual(0, status, output)
        self.assertIn('nothing to check', output)

    def test_a_manifest_already_on_the_target_branch_is_not_judged_again(self):
        old = self.repository.head()
        self.repository.manifest('old.json', [command_entry(old)])
        target = self.repository.commit('merged earlier')
        self.repository.write('core/src/main/java/a/B.java', 'class B { int x = 6; }\n')
        self.repository.commit('next change')
        status, output = self.check('--base-sha', target)
        self.assertEqual(0, status, output)
        self.assertIn('nothing to check', output)

    def test_a_modified_manifest_is_judged(self):
        old = self.repository.head()
        self.repository.manifest('old.json', [command_entry(old)])
        target = self.repository.commit('merged earlier')
        self.repository.write('core/src/main/java/a/B.java', 'class B { int x = 6; }\n')
        self.repository.manifest('old.json', [command_entry(old, name='again')])
        self.repository.commit('reuses the manifest')
        status, output = self.check('--base-sha', target)
        self.assertEqual(1, status, output)
        self.assertIn('old.json:again', output)

    def test_a_deleted_manifest_is_not_judged(self):
        self.repository.manifest('old.json', [command_entry(self.base)])
        target = self.repository.commit('merged earlier')
        self.repository.remove('.github/evidence/old.json')
        self.repository.commit('drop')
        status, output = self.check('--base-sha', target)
        self.assertEqual(0, status, output)

    def test_the_scope_starts_at_the_merge_base_not_at_the_target_tip(self):
        self.repository.git('checkout', '-q', '-b', 'feature')
        evidence_commit = self.repository.head()
        self.repository.manifest('change.json', [command_entry(evidence_commit)])
        self.repository.commit('feature manifest')
        self.repository.git('checkout', '-q', 'main')
        self.repository.manifest('other.json', [command_entry('f' * 40)])
        target = self.repository.commit('another change merged meanwhile')
        self.repository.git('checkout', '-q', 'feature')
        status, output = self.check('--base-sha', target)
        self.assertEqual(0, status, output)
        self.assertIn('change.json:unit', output)
        self.assertNotIn('other.json', output)

    def test_the_manifest_is_read_from_the_head_not_from_the_working_tree(self):
        self.repository.manifest('change.json', [command_entry(self.base)])
        self.repository.commit('manifest')
        self.repository.manifest('change.json', [command_entry('f' * 40)])
        status, output = self.check('--base-sha', self.base)
        self.assertEqual(0, status, output)

    def test_a_file_in_the_evidence_directory_that_is_not_a_manifest_fails_closed(self):
        for path in ('.github/evidence/notes.txt', '.github/evidence/sub/x.json',
                     '.github/evidence/1449.json'):
            with self.subTest(path=path):
                repository = Repository()
                self.addCleanup(repository.close)
                repository.write('README.md', 'x\n')
                base = repository.commit()
                repository.write(path, '{}\n')
                repository.commit()
                status, output = run_main(evidence, repository.root, 'check',
                                          '--base-sha', base)
                self.assertEqual(2, status, output)
                self.assertIn('is not a manifest', output)


class LedgerEntryTest(RepositoryTest):
    """CONV-307 'Ledger rows': a ledger entry against its run row, when a ledger is readable."""

    RUN = '20261123T101500Z-0123abcd'

    def ledger(self, commit, dirty=False, arm='candidate', extra=''):
        row = {'schema': 1, 'kind': 'run', 'run': self.RUN,
               'arms': {arm: {'commit': commit, 'dirty': dirty}}}
        self.ledgers = getattr(self, 'ledgers', 0) + 1
        path = self.state / ('ledger-%d.jsonl' % self.ledgers)
        path.write_text(extra + json.dumps({'kind': 'measurement', 'run': self.RUN}) + '\n' +
                        json.dumps(row) + '\n', encoding='utf-8')
        return str(path)

    def manifest_at_head(self, commit):
        self.repository.manifest('gate.json', [ledger_entry(commit, run=self.RUN)])
        self.repository.commit('manifest')

    def test_without_a_ledger_the_entry_is_judged_by_commit_and_says_so(self):
        self.manifest_at_head(self.base)
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop(evidence.LEDGER_VARIABLE, None)
            status, output = self.check('--base-sha', self.base)
        self.assertEqual(0, status, output)
        self.assertIn('ledger row not read', output)

    def test_a_matching_clean_row_holds(self):
        self.manifest_at_head(self.base)
        status, output = self.check('--base-sha', self.base, '--ledger', self.ledger(self.base))
        self.assertEqual(0, status, output)
        self.assertNotIn('not read', output)

    def test_the_ledger_variable_names_the_ledger(self):
        self.manifest_at_head(self.base)
        with patch.dict(os.environ, {evidence.LEDGER_VARIABLE: self.ledger('c' * 40)}):
            status, output = self.check('--base-sha', self.base)
        self.assertEqual(1, status, output)

    def test_a_row_of_another_commit_a_dirty_row_or_a_missing_row_fails(self):
        self.manifest_at_head(self.base)
        cases = [(self.ledger('c' * 40), 'not on'), (self.ledger(self.base, dirty=True), 'dirty'),
                 (self.ledger(self.base, arm='baseline'), 'has no arm candidate')]
        for ledger, reason in cases:
            with self.subTest(reason=reason):
                status, output = self.check('--base-sha', self.base, '--ledger', ledger)
                self.assertEqual(1, status, output)
                self.assertIn(reason, output)
        runs = {}
        self.assertIn('is not in the ledger',
                      evidence.ledger_mismatch(ledger_entry(self.base, run=self.RUN), runs))

    def test_the_mismatch_names_the_commit_the_run_measured(self):
        self.manifest_at_head(self.base)
        status, output = self.check('--base-sha', self.base, '--ledger', self.ledger('c' * 40))
        self.assertEqual(1, status, output)
        self.assertIn('run %s measured candidate on %s, not on %s' % (self.RUN, 'c' * 40,
                                                                      self.base), output)

    def test_a_run_row_whose_arms_is_not_an_object_has_no_arm(self):
        runs = {self.RUN: {'kind': 'run', 'run': self.RUN, 'arms': ['candidate']}}
        self.assertEqual('run %s has no arm candidate' % self.RUN,
                         evidence.ledger_mismatch(ledger_entry(self.base, run=self.RUN), runs))

    def test_a_blank_or_non_object_ledger_line_fails_closed(self):
        self.manifest_at_head(self.base)
        for extra, reason in (('\n', 'line 1 is not JSON'), ('[1]\n', 'line 1 is not a JSON object')):
            with self.subTest(reason=reason):
                status, output = self.check('--base-sha', self.base, '--ledger',
                                            self.ledger(self.base, extra=extra))
                self.assertEqual(2, status, output)
                self.assertIn(reason, output)

    def test_a_ledger_line_that_is_not_json_fails_closed(self):
        self.manifest_at_head(self.base)
        status, output = self.check('--base-sha', self.base, '--ledger',
                                    self.ledger(self.base, extra='{broken\n'))
        self.assertEqual(2, status, output)
        self.assertIn('line 1 is not JSON', output)

    def test_a_ledger_that_is_not_utf8_fails_closed(self):
        self.manifest_at_head(self.base)
        path = self.state / 'binary.jsonl'
        path.write_bytes(b'{"kind": "run", "run": "\xff"}\n')
        status, output = self.check('--base-sha', self.base, '--ledger', str(path))
        self.assertEqual(2, status, output)
        self.assertIn('is not valid UTF-8', output)

    def test_an_unreadable_ledger_fails_closed(self):
        self.manifest_at_head(self.base)
        status, output = self.check('--base-sha', self.base, '--ledger',
                                    str(self.repository.root / 'absent.jsonl'))
        self.assertEqual(2, status, output)
        self.assertIn('cannot be read', output)


class RerunTest(RepositoryTest):
    """CONV-307 'Re-running': cheap commands only, at the head, in a clean tree."""

    def commit_manifest(self, entries):
        self.repository.manifest('change.json', entries)
        return self.repository.commit('manifest')

    def test_a_cheap_command_is_run_again_and_must_return_its_status(self):
        marker = self.repository.root / 'ran'
        self.repository.write('.gitignore', 'ran\n')
        self.base = self.repository.commit('ignore')
        script = 'open(%r, "w").close()' % str(marker)
        head = self.commit_manifest([
            command_entry(self.base, 'agrees', [PYTHON, '-c', script], 0, True),
            command_entry(self.base, 'disagrees', [PYTHON, '-c', 'raise SystemExit(3)'], 0,
                          True)])
        status, output = self.check('--base-sha', self.base, '--rerun')
        self.assertEqual(1, status, output)
        self.assertTrue(marker.exists())
        self.assertIn('change.json:agrees: fresh (1 neutral path(s) since %s); re-run agrees'
                      % self.base, output)
        self.assertIn('change.json:disagrees: re-run exited 3, the record says 0', output)
        self.assertIn('1 evidence entry does not hold for %s' % head, output)

    def test_commands_not_marked_cheap_and_ledger_runs_are_never_run(self):
        marker = self.repository.root / 'ran'
        script = 'open(%r, "w").close()' % str(marker)
        self.commit_manifest([command_entry(self.base, 'slow', [PYTHON, '-c', script], 0, False),
                              ledger_entry(self.base)])
        status, output = self.check('--base-sha', self.base, '--rerun')
        self.assertEqual(0, status, output)
        self.assertFalse(marker.exists())

    def test_without_the_flag_nothing_is_run(self):
        self.commit_manifest([command_entry(self.base, 'x', [PYTHON, '-c', 'raise SystemExit(4)'],
                                            0, True)])
        status, output = self.check('--base-sha', self.base)
        self.assertEqual(0, status, output)

    def test_a_stale_entry_is_not_run(self):
        marker = self.repository.root / 'ran'
        script = 'open(%r, "w").close()' % str(marker)
        evidence_commit = self.base
        self.repository.write('build.gradle', 'x\n')
        self.repository.write('.gitignore', 'ran\n')
        self.commit_manifest([command_entry(evidence_commit, 'x', [PYTHON, '-c', script], 0,
                                            True)])
        status, output = self.check('--base-sha', self.base, '--rerun')
        self.assertEqual(1, status, output)
        self.assertFalse(marker.exists())

    def test_a_command_that_cannot_start_disagrees(self):
        self.commit_manifest([command_entry(self.base, 'x', ['no-such-command-here'], 0, True)])
        status, output = self.check('--base-sha', self.base, '--rerun')
        self.assertEqual(1, status, output)
        self.assertIn('cannot start no-such-command-here', output)

    def test_the_command_runs_from_the_repository_root_without_timed_variables(self):
        script = ('import os, sys; sys.exit(0 if os.getcwd() == %r and not any('
                  'v in os.environ for v in ("SIRIX_BENCH_LEDGER", "SIRIX_BENCH_TIER")) else 9)'
                  % str(self.repository.root.resolve()))
        self.commit_manifest([command_entry(self.base, 'x', [PYTHON, '-c', script], 0, True)])
        with patch.dict(os.environ, {'SIRIX_BENCH_LEDGER': '', 'SIRIX_BENCH_TIER': 'gate'}):
            status, output = self.check('--base-sha', self.base, '--rerun', '--ledger', '')
        self.assertEqual(0, status, output)

    def test_a_dirty_tree_or_another_checkout_is_refused(self):
        head = self.commit_manifest([command_entry(self.base, 'x', ['true'], 0, True)])
        self.repository.write('core/src/main/java/a/B.java', 'class B { int x = 9; }\n')
        status, output = self.check('--base-sha', self.base, '--rerun')
        self.assertEqual(2, status, output)
        self.assertIn('--rerun needs a working tree equal to the head outside .github/evidence/; '
                      'these paths differ: core/src/main/java/a/B.java', output)
        self.repository.git('checkout', '-q', '--', '.')
        self.repository.write('untracked.txt', 'x\n')
        status, output = self.check('--base-sha', self.base, '--rerun')
        self.assertEqual(2, status, output)
        self.assertIn('untracked.txt', output)
        self.repository.remove('untracked.txt')
        self.repository.write('.github/evidence/draft.json', '{}\n')
        status, output = self.check('--base-sha', self.base, '--rerun')
        self.assertEqual(0, status, output)
        status, output = self.check('--manifest', str(self.repository.root /
                                                      '.github/evidence/change.json'),
                                    '--rerun', '--head', self.base)
        self.assertEqual(2, status, output)
        self.assertIn('not at %s' % self.base, output)
        self.assertNotEqual(head, self.base)


class RecordTest(RepositoryTest):
    """CONV-307 'Recording': run in a clean tree, record the head and the status, replace by id."""

    def manifest_path(self, name='change.json'):
        return str(self.repository.root / '.github/evidence' / name)

    def read(self, name='change.json'):
        return json.loads((self.repository.root / '.github/evidence' / name).read_text())

    def test_record_runs_the_command_and_writes_head_and_status(self):
        status, output = run_main(evidence, self.repository.root, 'record', '--manifest',
                                  self.manifest_path(), '--id', 'unit', '--rerun', '--',
                                  PYTHON, '-c', 'raise SystemExit(5)')
        self.assertEqual(0, status, output)
        self.assertEqual({'schema': 1, 'entries': [
            {'id': 'unit', 'kind': 'command', 'commit': self.base,
             'argv': [PYTHON, '-c', 'raise SystemExit(5)'], 'exit': 5, 'rerun': True}]},
            self.read())
        self.assertIn('recorded unit: exit 5 on %s' % self.base, output)

    def test_record_without_a_separator_and_without_rerun(self):
        status, output = run_main(evidence, self.repository.root, 'record', '--manifest',
                                  self.manifest_path(), '--id', 'unit', 'true')
        self.assertEqual(0, status, output)
        self.assertEqual(['true'], self.read()['entries'][0]['argv'])
        self.assertFalse(self.read()['entries'][0]['rerun'])

    def test_recording_an_id_again_replaces_it_and_keeps_the_others(self):
        for name, script in (('a', 'pass'), ('b', 'pass'), ('a', 'raise SystemExit(2)')):
            status, output = run_main(evidence, self.repository.root, 'record', '--manifest',
                                      self.manifest_path(), '--id', name, '--', PYTHON, '-c',
                                      script)
            self.assertEqual(0, status, output)
        entries = self.read()['entries']
        self.assertEqual([('a', 2), ('b', 0)], [(entry['id'], entry['exit'])
                                                 for entry in entries])

    def test_record_refuses_a_dirty_tree_and_runs_nothing(self):
        marker = self.repository.root / 'ran'
        self.repository.write('core/src/main/java/a/B.java', 'class B { int x = 9; }\n')
        status, output = run_main(evidence, self.repository.root, 'record', '--manifest',
                                  self.manifest_path(), '--id', 'unit', '--', PYTHON, '-c',
                                  'open(%r, "w").close()' % str(marker))
        self.assertEqual(2, status, output)
        self.assertFalse(marker.exists())

    def test_record_counts_a_staged_rename_as_a_difference(self):
        self.repository.git('mv', 'core/src/main/java/a/B.java', 'core/src/main/java/a/C.java')
        status, output = run_main(evidence, self.repository.root, 'record', '--manifest',
                                  self.manifest_path(), '--id', 'unit', '--', 'true')
        self.assertEqual(2, status, output)
        self.assertIn('core/src/main/java/a/C.java', output)
        self.assertNotIn('B.java', output.replace('C.java', ''))

    def test_record_names_every_differing_path(self):
        self.repository.write('one.txt', 'x\n')
        self.repository.write('two.txt', 'x\n')
        self.repository.write('README.md', 'changed\n')
        status, output = run_main(evidence, self.repository.root, 'record', '--manifest',
                                  self.manifest_path(), '--id', 'unit', '--', 'true')
        self.assertEqual(2, status, output)
        self.assertIn('record needs a working tree equal to the head outside .github/evidence/; '
                      'these paths differ: README.md, one.txt, two.txt', output)

    def test_a_staged_rename_and_a_later_path_are_both_named(self):
        self.repository.git('mv', 'core/src/main/java/a/B.java', 'core/src/main/java/a/C.java')
        self.repository.write('z.txt', 'x\n')
        with self.assertRaises(evidence.EvidenceError) as raised:
            evidence.require_clean(self.repository.root, 'record')
        self.assertTrue(str(raised.exception).endswith(
            'these paths differ: core/src/main/java/a/C.java, z.txt'), str(raised.exception))

    def test_the_manifest_is_written_indented_with_a_final_newline(self):
        evidence.write_entries(Path(self.manifest_path()), [command_entry(self.base)])
        expected = json.dumps({'schema': 1, 'entries': [command_entry(self.base)]}, indent=2)
        self.assertEqual(expected + '\n', Path(self.manifest_path()).read_text())

    def test_record_refuses_a_manifest_outside_the_evidence_directory(self):
        outside = str(self.repository.root / 'evidence.json')
        status, output = run_main(evidence, self.repository.root, 'record',
                                  '--manifest', outside, '--id', 'unit', '--', 'true')
        self.assertEqual(2, status, output)
        self.assertIn('manifest %s resolves to' % outside, output)
        for path in (self.manifest_path('12.json'), self.manifest_path('Change.json'),
                     self.manifest_path('nested/change.json')):
            with self.subTest(path=path):
                status, output = run_main(evidence, self.repository.root, 'record',
                                          '--manifest', path, '--id', 'unit', '--', 'true')
                self.assertEqual(2, status, output)
                self.assertIn('a manifest is .github/evidence/<name>.json', output)

    def test_record_refuses_an_empty_command_and_one_that_cannot_start(self):
        status, output = run_main(evidence, self.repository.root, 'record', '--manifest',
                                  self.manifest_path(), '--id', 'unit', '--')
        self.assertEqual(2, status, output)
        self.assertIn('record needs the command to run after --', output)
        status, output = run_main(evidence, self.repository.root, 'record', '--manifest',
                                  self.manifest_path(), '--id', 'unit', '--',
                                  'no-such-command-here')
        self.assertEqual(2, status, output)
        self.assertIn('cannot start no-such-command-here', output)
        self.assertFalse(Path(self.manifest_path()).exists())

    def test_record_ledger_writes_the_entry_and_runs_nothing(self):
        status, output = run_main(evidence, self.repository.root, 'record-ledger', '--manifest',
                                  self.manifest_path(), '--id', 'gate', '--run',
                                  '20261123T101500Z-0123abcd', '--arm', 'candidate',
                                  '--commit', self.base)
        self.assertEqual(0, status, output)
        self.assertEqual([ledger_entry(self.base)], self.read()['entries'])
        self.assertIn('recorded gate: ledger run 20261123T101500Z-0123abcd, arm candidate, on %s'
                      % self.base, output)

    def test_record_ledger_checks_the_row_when_a_ledger_is_named(self):
        ledger = self.state / 'ledger.jsonl'
        ledger.write_text(json.dumps({'kind': 'run', 'run': '20261123T101500Z-0123abcd',
                                      'arms': {'candidate': {'commit': 'c' * 40,
                                                             'dirty': False}}}) + '\n')
        status, output = run_main(evidence, self.repository.root, 'record-ledger', '--manifest',
                                  self.manifest_path(), '--id', 'gate', '--run',
                                  '20261123T101500Z-0123abcd', '--arm', 'candidate',
                                  '--commit', self.base, '--ledger', str(ledger))
        self.assertEqual(2, status, output)
        self.assertIn('measured candidate on %s' % ('c' * 40), output)
        self.assertFalse(Path(self.manifest_path()).exists())
        with patch.dict(os.environ, {evidence.LEDGER_VARIABLE: str(ledger)}):
            status, output = run_main(evidence, self.repository.root, 'record-ledger',
                                      '--manifest', self.manifest_path(), '--id', 'gate',
                                      '--run', '20261123T101500Z-0123abcd', '--arm', 'candidate',
                                      '--commit', self.base)
        self.assertEqual(2, status, output)
        ledger.write_text(json.dumps({'kind': 'run', 'run': '20261123T101500Z-0123abcd',
                                      'arms': {'candidate': {'commit': self.base,
                                                             'dirty': False}}}) + '\n')
        status, output = run_main(evidence, self.repository.root, 'record-ledger', '--manifest',
                                  self.manifest_path(), '--id', 'gate', '--run',
                                  '20261123T101500Z-0123abcd', '--arm', 'candidate',
                                  '--commit', self.base, '--ledger', str(ledger))
        self.assertEqual(0, status, output)
        self.assertEqual([ledger_entry(self.base)], self.read()['entries'])

    def test_record_ledger_refuses_bad_input(self):
        for arguments in (('--run', 'later', '--arm', 'candidate', '--commit', self.base),
                          ('--run', '20261123T101500Z-0123abcd', '--arm', 'x', '--commit',
                           self.base),
                          ('--run', '20261123T101500Z-0123abcd', '--arm', 'head', '--commit',
                           'e' * 40)):
            # The last case names a commit that is not in the clone.
            with self.subTest(arguments=arguments):
                status, output = run_main(evidence, self.repository.root, 'record-ledger',
                                          '--manifest', self.manifest_path(), '--id', 'gate',
                                          *arguments)
                self.assertEqual(2, status, output)
                if arguments[1] == 'later' or arguments[3] == 'x':
                    self.assertIn('change.json:gate: ', output)
        self.assertIn('--commit %s is not a commit in this clone' % ('e' * 40), output)

    def test_write_entries_refuses_an_invalid_entry_and_keeps_the_file(self):
        path = Path(self.manifest_path())
        evidence.write_entries(path, [command_entry(self.base)])
        before = path.read_text()
        with self.assertRaisesRegex(evidence.EvidenceError,
                                    'change.json:unit: exit must be an integer'):
            evidence.write_entries(path, [dict(command_entry(self.base), exit='x')])
        self.assertEqual(before, path.read_text())


class FailBeforeEntryTest(RepositoryTest):
    """CONV-308 'Output', as the check judges it: only a consistent proven entry holds."""

    def judge(self, **overrides):
        self.repository.write('core/src/test/java/a/BTest.java', 'class BTest {}\n')
        head = self.repository.commit('fix and test')
        entry = fail_before_entry(head, overrides.pop('base', self.base), **overrides)
        return evidence.fail_before_holds(self.repository.root, entry)

    def test_a_consistent_proven_entry_holds(self):
        self.assertEqual([], self.judge())

    def test_a_verdict_other_than_proven_fails(self):
        for verdict in ('passes-before', 'fails-at-head', 'no-result'):
            with self.subTest(verdict=verdict):
                self.assertEqual(['verdict is %s, not proven' % verdict],
                                 self.judge(verdict=verdict))

    def test_the_problems_say_which_arm_failed(self):
        self.assertEqual(['the head arm did not pass: exit 1, 2 test(s), 0 skipped, 0 failed'],
                         self.judge(head_exit=1))
        self.assertEqual(['the base arm recorded no failing test'], self.judge(base_failed=0))

    def test_counts_that_contradict_proven_fail(self):
        cases = [dict(head_exit=1), dict(head_exit=None), dict(head_failed=1),
                 dict(head_tests=0), dict(head_tests=2, head_skipped=2),
                 dict(head_tests=None), dict(head_skipped=None),
                 dict(base_failed=0), dict(base_failed=None)]
        for overrides in cases:
            with self.subTest(overrides=overrides):
                self.assertEqual(1, len(self.judge(**overrides)))

    def test_a_base_that_is_not_an_ancestor_fails(self):
        self.repository.git('checkout', '-q', '-b', 'side')
        side = self.repository.commit('side')
        self.repository.git('checkout', '-q', 'main')
        problems = self.judge(base=side)
        self.assertEqual(['base %s is not an ancestor of %s' % (side, self.repository.head())],
                         problems)

    def test_a_base_that_is_not_in_the_clone_fails_closed(self):
        with self.assertRaisesRegex(evidence.EvidenceError,
                                    'base of fail-before-x %s is not a commit' % ('d' * 40)):
            self.judge(base='d' * 40)

    def test_the_check_fails_on_an_unproven_entry(self):
        self.repository.write('core/src/test/java/a/BTest.java', 'class BTest {}\n')
        head = self.repository.commit('fix and test')
        self.repository.manifest('fix.json', [fail_before_entry(head, self.base,
                                                                verdict='passes-before')])
        self.repository.commit('manifest')
        status, output = self.check('--base-sha', self.base)
        self.assertEqual(1, status, output)
        self.assertIn('fix.json:fail-before-x: verdict is passes-before', output)


class FailClosedTest(RepositoryTest):
    """CONV-307 'Fail closed': input the check cannot judge exits 2, never 0."""

    def committed_manifest(self, text):
        self.repository.write('.github/evidence/change.json', text)
        self.repository.commit('manifest')
        return self.check('--base-sha', self.base)

    def test_invalid_json_or_utf8_exits_2(self):
        for text, reason in (('{', 'not valid JSON'), (b'{"\xff"}', 'not valid UTF-8')):
            with self.subTest(reason=reason):
                status, output = self.committed_manifest(text)
                self.assertEqual(2, status, output)
                self.assertIn('.github/evidence/change.json is ' + reason, output)

    def test_an_evidence_commit_missing_from_the_clone_exits_2(self):
        status, output = self.committed_manifest(json.dumps(
            {'schema': 1, 'entries': [command_entry('e' * 40)]}))
        self.assertEqual(2, status, output)
        self.assertIn('commit of unit %s is not a commit in this clone' % ('e' * 40), output)

    def test_a_malformed_or_unknown_base_or_head_exits_2(self):
        for arguments in (('--base-sha', 'main'), ('--base-sha', 'e' * 40),
                          ('--base-sha', self.base, '--head', 'HEAD')):
            with self.subTest(arguments=arguments):
                status, output = self.check(*arguments)
                self.assertEqual(2, status, output)

    def test_a_malformed_head_is_named(self):
        status, output = self.check('--base-sha', self.base, '--head', 'HEAD')
        self.assertIn('--head must be a full 40-character', output)

    def test_a_named_manifest_that_is_not_json_is_named(self):
        path = self.repository.write('loose.json', '{')
        status, output = self.check('--manifest', str(path))
        self.assertEqual(2, status, output)
        self.assertIn('%s is not valid JSON' % path, output)

    def test_a_refusal_names_the_manifest_as_it_was_given(self):
        self.repository.write('notes/loose.json', '{')
        given = str(self.repository.root / 'notes' / '..' / 'notes' / 'loose.json')
        status, output = self.check('--manifest', given)
        self.assertEqual(2, status, output)
        self.assertIn('::error::%s is not valid JSON' % given, output)

    def test_recording_into_a_malformed_manifest_names_it(self):
        path = self.repository.root / '.github' / 'evidence' / 'change.json'
        self.repository.write('.github/evidence/change.json', '{')
        self.repository.commit('malformed manifest')
        status, output = run_main(evidence, self.repository.root, 'record', '--manifest',
                                  str(path), '--id', 'unit', '--', 'true')
        self.assertEqual(2, status, output)
        self.assertIn('::error::%s is not valid JSON' % path, output)

    def test_a_failing_git_whose_message_is_not_utf8_is_still_refused(self):
        alias = 'alias.fail=!printf "\\377" >&2; false'
        with self.assertRaisesRegex(evidence.EvidenceError, 'failed with status 1'):
            evidence.git_bytes(self.repository.root, '-c', alias, 'fail')

    def test_a_named_manifest_that_cannot_be_read_exits_2(self):
        status, output = self.check('--manifest', str(self.repository.root / 'absent.json'))
        self.assertEqual(2, status, output)
        self.assertIn('cannot be read', output)

    def test_a_failing_git_invocation_exits_2(self):
        with self.assertRaisesRegex(evidence.EvidenceError, 'failed with status'):
            evidence.git(self.repository.root, 'show', 'no-such-ref')
        with self.assertRaisesRegex(evidence.EvidenceError, 'not valid UTF-8'):
            self.repository.write('bin.txt', b'\xff\n')
            evidence.git(self.repository.root, 'show', self.repository.commit() + ':bin.txt')

    def test_every_required_option_is_required(self):
        manifest = str(self.repository.root / '.github/evidence/x.json')
        ledger = ['--run', '20261123T101500Z-0123abcd', '--arm', 'head', '--commit', self.base]
        cases = [(), ('record', '--id', 'x', '--', 'true'),
                 ('record', '--manifest', manifest, '--', 'true'),
                 ('record-ledger', '--id', 'x') + tuple(ledger)]
        for flag in ('--run', '--arm', '--commit'):
            index = ledger.index(flag)
            rest = ledger[:index] + ledger[index + 2:]
            cases.append(('record-ledger', '--manifest', manifest, '--id', 'x') + tuple(rest))
        cases.append(('record-ledger', '--manifest', manifest) + tuple(ledger))
        for arguments in cases:
            with self.subTest(arguments=arguments):
                status, output = run_main(evidence, self.repository.root, *arguments)
                self.assertEqual(2, status)
                self.assertIn('required', output)
        self.assertFalse(Path(manifest).exists())

    def test_the_scope_options_are_required_and_exclusive(self):
        status, output = self.check()
        self.assertEqual(2, status)
        self.assertIn('one of the arguments --base-sha --manifest is required', output)
        status, _ = self.check('--base-sha', self.base, '--manifest', 'x.json')
        self.assertEqual(2, status)


class ConfinementTest(RepositoryTest):
    """CONV-309: what may come from the command line - manifest and ledger paths inside their
    allowed roots, links resolved first, and revisions that git cannot read as options."""

    def outside(self, name):
        directory = Path(tempfile.mkdtemp(prefix='evidence-outside-'))
        self.addCleanup(shutil.rmtree, str(directory), True)
        return directory / name

    def manifest_file(self, path):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(evidence.manifest_text({'schema': 1,
                                                'entries': [command_entry(self.base)]}))
        return path

    def ledger_file(self, path):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({'kind': 'run', 'run': LedgerEntryTest.RUN, 'arms': {
            'candidate': {'commit': self.base, 'dirty': False}}}) + '\n')
        return path

    def judge_manifest(self, path):
        return self.check('--manifest', str(path))

    def judge_ledger(self, path):
        self.repository.manifest('gate.json', [ledger_entry(self.base, run=LedgerEntryTest.RUN)])
        self.repository.commit('manifest')
        return self.check('--base-sha', self.base, '--ledger', str(path))

    def assert_refused(self, result, what, path):
        status, output = result
        self.assertEqual(2, status, output)
        self.assertIn('%s %s resolves to %s, which is outside' % (what, path,
                                                                 os.path.realpath(path)), output)

    def test_a_manifest_inside_the_repository_is_read(self):
        path = self.manifest_file(self.repository.root / 'notes' / 'm.json')
        status, output = self.judge_manifest(path)
        self.assertEqual(0, status, output)
        self.assertIn('m.json:unit: fresh', output)

    def test_a_manifest_outside_the_repository_is_refused(self):
        path = self.manifest_file(self.outside('m.json'))
        self.assert_refused(self.judge_manifest(path), 'manifest', path)

    def test_a_manifest_that_escapes_by_dot_dot_is_refused(self):
        outside = self.manifest_file(self.outside('m.json'))
        path = self.repository.root / '..' / outside.parent.name / 'm.json'
        self.assertTrue(path.exists())
        self.assert_refused(self.judge_manifest(path), 'manifest', path)

    def test_a_link_inside_the_repository_is_judged_by_its_target(self):
        target = self.manifest_file(self.outside('m.json'))
        escaping = self.repository.root / 'escape.json'
        os.symlink(str(target), str(escaping))
        self.assert_refused(self.judge_manifest(escaping), 'manifest', escaping)
        inner = self.manifest_file(self.repository.root / 'notes' / 'inner.json')
        staying = self.repository.root / 'stay.json'
        os.symlink(str(inner), str(staying))
        status, output = self.judge_manifest(staying)
        self.assertEqual(0, status, output)

    def test_a_ledger_inside_the_repository_is_read(self):
        # An untracked ledger in the working tree, as an operator's checkout would hold it.
        (self.repository.root / '.git' / 'info' / 'exclude').write_text('bench/\n')
        path = self.ledger_file(self.repository.root / 'bench' / 'ledger.jsonl')
        status, output = self.judge_ledger(path)
        self.assertEqual(0, status, output)
        self.assertNotIn('not read', output)

    def test_a_ledger_in_the_state_directory_of_xdg_state_home_is_read(self):
        path = self.ledger_file(self.state / 'ledger.jsonl')
        status, output = self.judge_ledger(path)
        self.assertEqual(0, status, output)

    def test_without_xdg_state_home_the_state_directory_is_under_the_home(self):
        home = self.outside('home')
        path = self.ledger_file(home / '.local' / 'state' / 'sirix-bench' / 'ledger.jsonl')
        for value in (None, 'relative/state'):
            with self.subTest(xdg_state_home=value), patch.dict(os.environ, {'HOME': str(home)}):
                if value is None:
                    os.environ.pop(evidence.STATE_VARIABLE, None)
                else:
                    os.environ[evidence.STATE_VARIABLE] = value
                self.assertEqual([str(self.repository.root),
                                  str(home / '.local' / 'state' / 'sirix-bench')],
                                 evidence.ledger_roots(self.repository.root))
                self.assertIn(LedgerEntryTest.RUN, evidence.load_ledger(self.repository.root,
                                                                        str(path)))
        self.assert_refused(self.judge_ledger(path), 'ledger', path)

    def test_a_ledger_outside_both_roots_is_refused(self):
        for path in (self.ledger_file(self.outside('ledger.jsonl')),
                     self.ledger_file(self.state_home / 'ledger.jsonl'),
                     self.ledger_file(self.state_home / 'sirix-bench-other' / 'ledger.jsonl')):
            with self.subTest(path=path):
                with self.assertRaises(evidence.EvidenceError) as raised:
                    evidence.load_ledger(self.repository.root, str(path))
                self.assertIn('ledger %s resolves to %s, which is outside %s and %s' % (
                    path, os.path.realpath(path), self.repository.root, self.state),
                    str(raised.exception))
        path = self.ledger_file(self.outside('ledger.jsonl'))
        self.assert_refused(self.judge_ledger(path), 'ledger', path)

    def test_a_ledger_that_escapes_the_state_directory_is_refused(self):
        outside = self.ledger_file(self.state_home / 'ledger.jsonl')
        dotted = self.state / '..' / 'ledger.jsonl'
        link = self.state / 'link.jsonl'
        os.symlink(str(outside), str(link))
        for path in (dotted, link):
            with self.subTest(path=path), self.assertRaisesRegex(evidence.EvidenceError,
                                                                 'which is outside'):
                evidence.load_ledger(self.repository.root, str(path))

    def test_record_ledger_reads_a_ledger_inside_the_repository(self):
        (self.repository.root / '.git' / 'info' / 'exclude').write_text('bench/\n')
        path = self.ledger_file(self.repository.root / 'bench' / 'ledger.jsonl')
        status, output = run_main(evidence, self.repository.root, 'record-ledger', '--manifest',
                                  str(self.repository.root / '.github/evidence/g.json'),
                                  '--id', 'gate', '--run', LedgerEntryTest.RUN, '--arm',
                                  'candidate', '--commit', self.base, '--ledger', str(path))
        self.assertEqual(0, status, output)
        self.assertIn('recorded gate: ledger run %s' % LedgerEntryTest.RUN, output)

    def test_record_ledger_reads_only_a_confined_ledger(self):
        path = self.ledger_file(self.outside('ledger.jsonl'))
        status, output = run_main(evidence, self.repository.root, 'record-ledger', '--manifest',
                                  str(self.repository.root / '.github/evidence/g.json'),
                                  '--id', 'gate', '--run', LedgerEntryTest.RUN, '--arm',
                                  'candidate', '--commit', self.base, '--ledger', str(path))
        self.assertEqual(2, status, output)
        self.assertIn('which is outside', output)

    def test_a_record_manifest_that_escapes_the_evidence_directory_is_refused(self):
        outside = self.outside('change.json')
        link = self.repository.root / '.github' / 'evidence' / 'change.json'
        link.parent.mkdir(parents=True)
        os.symlink(str(outside), str(link))
        status, output = run_main(evidence, self.repository.root, 'record', '--manifest',
                                  str(link), '--id', 'unit', '--', 'true')
        self.assertEqual(2, status, output)
        self.assertIn('which is outside', output)
        self.assertFalse(outside.exists())

    def test_revisions_from_the_command_line(self):
        for value in ('main', 'origin/main', 'release/1.0', 'v1.2.3', 'fix-1_a', 'abcd',
                      'a' * 40):
            with self.subTest(accepted=value):
                self.assertEqual(value, evidence.require_revision(value, '--base'))
        for value in ('-x', '--all', '', ' ', 'a b', 'a..b', 'a//b', 'a/.b', '.a', 'a.',
                      'a/', 'a.lock', 'a.lock/b', 'HEAD@{1}', 'main~1', 'main^', 'a:b', 'a*',
                      None):
            with self.subTest(refused=value), self.assertRaisesRegex(
                    evidence.EvidenceError, '--base must be a hexadecimal commit ID or a ref'):
                evidence.require_revision(value, '--base')


class CommandLineTest(RepositoryTest):
    """CONV-307 as a program: the script finds the repository it is installed in."""

    def test_the_installed_script_judges_its_own_repository(self):
        installed = self.repository.root / '.github' / 'scripts' / 'evidence_manifest.py'
        installed.parent.mkdir(parents=True)
        installed.write_text(Path(evidence.__file__).read_text())
        self.repository.write('.gitignore', '__pycache__/\n')
        installed_at = self.repository.commit('install')
        self.repository.manifest('change.json', [command_entry(installed_at)])
        self.repository.commit('manifest')
        completed = subprocess.run([PYTHON, '-B', str(installed), 'check', '--base-sha',
                                    self.base], capture_output=True, text=True,
                                   cwd=str(self.repository.root.parent))
        self.assertEqual(0, completed.returncode, completed.stdout + completed.stderr)
        self.assertIn('change.json:unit: fresh', completed.stdout)


class OutputTest(RepositoryTest):
    """CONV-307 'Fail closed', last sentence: one line per entry, an annotation per failure."""

    def test_each_failure_is_an_annotation_on_the_manifest(self):
        evidence_commit = self.repository.head()
        self.repository.write('build.gradle', 'x\n')
        self.repository.manifest('change.json', [command_entry(evidence_commit, 'one'),
                                                 command_entry(evidence_commit, 'two')])
        head = self.repository.commit('manifest')
        status, output = self.check('--base-sha', self.base)
        self.assertEqual(1, status, output)
        lines = output.splitlines()
        self.assertEqual(2, len([line for line in lines if line.startswith(
            '::error file=.github/evidence/change.json::.github/evidence/change.json:')]))
        self.assertIn('2 evidence entries do not hold for %s' % head, output)

    def test_each_judged_entry_is_one_line(self):
        self.repository.manifest('change.json', [command_entry(self.base)])
        status, output = self.check('--manifest',
                                    str(self.repository.root / '.github/evidence/change.json'))
        self.assertEqual(0, status, output)
        self.assertIn('%s:unit: fresh (the head)' % (self.repository.root /
                                                    '.github/evidence/change.json'),
                      output.splitlines())

    def test_a_single_failure_is_counted_in_the_singular(self):
        evidence_commit = self.repository.head()
        self.repository.write('build.gradle', 'x\n')
        self.repository.manifest('change.json', [command_entry(evidence_commit)])
        self.repository.commit('manifest')
        status, output = self.check('--base-sha', self.base)
        self.assertEqual(1, status, output)
        self.assertIn('1 evidence entry does not hold', output)

    def test_an_input_error_is_an_annotation(self):
        status, output = self.check('--base-sha', 'main')
        self.assertEqual(2, status)
        self.assertTrue(output.startswith('::error::--base-sha must be'), output)

    def test_garbage_an_earlier_test_left_does_not_reach_the_output(self):
        # An earlier test's unreachable object whose finalizer writes to stderr - as Python 3.14
        # does for an HTTPError nobody closed - must not end up in this script's output when a
        # collection runs while the output is captured.
        class Noisy:
            def __del__(self):
                sys.stderr.write('noise from an earlier test\n')

        gc.disable()
        self.addCleanup(gc.enable)
        noisy = Noisy()
        noisy.cycle = noisy
        del noisy
        real_main = evidence.main

        def main_collecting_first(arguments):
            gc.collect()
            return real_main(arguments)

        around = io.StringIO()
        with patch.object(evidence, 'main', main_collecting_first), \
                contextlib.redirect_stderr(around):
            status, output = self.check('--base-sha', 'main')
        self.assertEqual('noise from an earlier test\n', around.getvalue())
        self.assertEqual(2, status)
        self.assertTrue(output.startswith('::error::--base-sha must be'), output)


if __name__ == '__main__':
    unittest.main()
