"""CONV-205, sources outside the build: a bundle settings.gradle does not build fails nothing (no JVM).

Derived from the requirement, not from the reporter: every observation is a manifest, a Gradle
command line, an exit status, `results.json`, `summary.md` or a refusal, over real git histories.
"""
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_pr_mutation import class_bytes  # noqa: E402
# The same module object the fixture's `run` patches, loaded under the name `pr_mutation`.
from test_pr_mutation_comment_only import history, mutation  # noqa: E402

# sirix-query sorts after sirix-distributed and sirix-gui in Git's path order.
QUERY = 'bundles/sirix-query/'
CORE = 'bundles/sirix-core/'
FOO = 'src/main/java/a/Foo.java'
GUI = 'bundles/sirix-gui/src/main/java/org/sirix/gui/View.java'
DISTRIBUTED = 'bundles/sirix-distributed/src/main/kotlin/io/sirix/node/Node.kt'
NEW = 'bundles/new-module/src/main/java/a/Added.java'
SETTINGS = ("rootProject.name = 'fixture'\n"
            "include(':sirix-core')\n"
            "include(':sirix-query')\n"
            "include(':new-module')\n"
            "project(':sirix-core').projectDir = file('bundles/sirix-core')\n"
            "project(':sirix-query').projectDir = file('bundles/sirix-query')\n"
            "project(':new-module').projectDir = file(\"bundles/new-module\")\n")


def plain(summary):
    """The summary as read, without the Markdown escapes of its paths."""
    return summary.replace('\\', '')


# @Verifies("CONV-205")
class NotBuiltTest(unittest.TestCase):
    """A changed source of a bundle the build does not include is listed and fails nothing."""

    def base(self, repository, settings=SETTINGS, modules=(QUERY,)):
        """Built modules with a test and a compiled class each, and the given settings.gradle."""
        files = {'settings.gradle': settings}
        for module in modules:
            compiled = repository.root / module / 'build/classes/java/main/a/Foo.class'
            compiled.parent.mkdir(parents=True)
            compiled.write_bytes(class_bytes('a/Foo', 'Foo.java'))
            files[module + FOO] = 'package a;\nclass Foo { int x = 1; }\n'
            files[module + 'src/test/java/a/FooTest.java'] = 'package a;\nclass FooTest {}\n'
        repository.write({'.gitignore': 'build/\n'})
        return repository.commit(files)

    QUERY_EDIT = {QUERY + FOO: 'package a;\nclass Foo { int x = 2; }\n'}
    # A bundle's build file is usually edited with its sources; Git lists it before them.
    UNBUILT_EDIT = {'bundles/sirix-gui/build.gradle': 'plugins { id "java" }\n',
                    GUI: 'package org.sirix.gui;\nclass View { int x = 1; }\n',
                    DISTRIBUTED: 'package io.sirix.node\nclass Node(val x: Int)\n'}

    def analysed(self, edits, settings=SETTINGS):
        with history() as repository:
            base = self.base(repository, settings)
            repository.commit(edits)
            manifest = repository.select(base)
            return (manifest, *repository.run(base))

    def test_an_unbuilt_bundle_is_listed_and_the_built_module_is_analysed_unchanged(self):
        _, code, alone, _, _ = self.analysed(self.QUERY_EDIT)
        self.assertEqual((code, alone), (0, {'sirix-query': {'targets': ['a.Foo'],
                                                             'tests': ['a.FooTest*']}}))
        manifest, code, together, results, summary = self.analysed(
            {**self.QUERY_EDIT, **self.UNBUILT_EDIT})
        self.assertEqual((code, together), (0, alone))
        self.assertEqual(manifest['modules'], {'sirix-query': [FOO]})
        self.assertEqual(manifest['not_built'], [DISTRIBUTED, GUI])
        self.assertEqual(results['not_built'], [DISTRIBUTED, GUI])
        self.assertEqual([module['module'] for module in results['modules']], ['sirix-query'])
        self.assertIn('Not built, not mutated: 2.', summary)
        for path in (GUI, DISTRIBUTED):
            self.assertIn(f'- {path}\n', plain(summary))

    def test_a_pr_of_unbuilt_bundles_alone_starts_no_analysis_and_is_clean(self):
        manifest, code, commands, results, summary = self.analysed(self.UNBUILT_EDIT)
        self.assertEqual((code, commands, results['modules']), (0, {}, []))
        self.assertEqual((manifest['modules'], manifest['changed_lines']), ({}, {}))
        self.assertEqual(manifest['not_built'], [DISTRIBUTED, GUI])
        self.assertIn('PIT skipped', summary)
        self.assertIn(f'- {GUI}\n', plain(summary))

    def test_a_pr_of_built_sources_records_no_unbuilt_listing(self):
        manifest, _, _, results, summary = self.analysed(self.QUERY_EDIT)
        self.assertNotIn('not_built', manifest)
        self.assertEqual(results['not_built'], [])
        self.assertNotIn('Not built', summary)

    def test_a_test_or_resource_of_an_unbuilt_bundle_is_not_listed(self):
        manifest, code, _, results, _ = self.analysed(
            {'bundles/sirix-gui/src/test/java/org/sirix/gui/ViewTest.java': 'class ViewTest {}\n',
             'bundles/sirix-gui/src/main/resources/view.properties': 'a=b\n',
             'bundles/sirix-saxon/src/main': 'a file where a source tree would start\n'})
        self.assertEqual((code, results['not_built']), (0, []))
        self.assertNotIn('not_built', manifest)

    def test_a_bundle_named_only_in_a_comment_is_not_built(self):
        settings = ("rootProject.name = 'fixture'\n"
                    "// project(':sirix-gui').projectDir = file('bundles/sirix-gui')\n"
                    "/* project(':sirix-distributed').projectDir =\n"
                    "   file('bundles/sirix-distributed') */\n"
                    "project(':sirix-core').projectDir = file('bundles/sirix-core')\n"
                    "project(':sirix-query').projectDir = file('bundles/sirix-query')\n"
                    "def site = 'https://example.invalid/'; project(':new-module')"
                    ".projectDir = /* moved */ file('bundles/new-module') // built\n")
        manifest, code, _, results, _ = self.analysed(self.UNBUILT_EDIT, settings)
        self.assertEqual((code, manifest['not_built'], results['not_built']),
                         (0, [DISTRIBUTED, GUI], [DISTRIBUTED, GUI]))
        # The assignment after a string holding `//`, around a comment, is code: it is built.
        with history() as repository:
            base = self.base(repository, settings)
            repository.commit({NEW: 'package a;\nclass Added {}\n'})
            with self.assertRaisesRegex(ValueError, f'Unknown module for changed source: {NEW}'):
                repository.select(base)

    def test_a_built_bundle_the_module_table_does_not_name_still_fails(self):
        with history() as repository:
            base = self.base(repository)
            repository.commit({**self.UNBUILT_EDIT, NEW: 'package a;\nclass Added {}\n'})
            with self.assertRaisesRegex(ValueError, f'Unknown module for changed source: {NEW}'):
                repository.select(base)
            self.assertFalse((repository.root.parent / 'selected' / 'selection.json').exists())

    # Gradle itself reports bundles/new-module as a project directory for each of these.
    SPELLINGS = (
        "include ':new-module'; project(':new-module').projectDir = file 'bundles/new-module'",
        "include(':n'); project(':n').projectDir = new File(settingsDir, 'bundles/new-module')",
        "include(':n'); project(':n').projectDir = new File(rootDir, \"bundles/new-module\")",
        "include(':n'); project(':n').projectDir = file(\"$rootDir/bundles/new-module\")",
        "include(':n'); project(':n').projectDir = file('./bundles/new-module/')",
        "include(':n'); project(':n').setProjectDir(file('bundles/new-module'))",
        "include(':n'); project(':n').with { projectDir = file('bundles/new-module') }",
        "['new-module'].each { include it; project(\":$it\").projectDir = file(\"bundles/$it\") }",
        "include(':bundles:new-module')",
        "include 'bundles:new-module'")

    def test_a_built_bundle_still_fails_in_every_spelling_of_its_directory(self):
        settings = SETTINGS.partition("include(':new-module')")[0] + (
            "project(':sirix-core').projectDir = file('bundles/sirix-core')\n"
            "project(':sirix-query').projectDir = file('bundles/sirix-query')\n")
        for spelling in self.SPELLINGS:
            with self.subTest(settings=spelling), history() as repository:
                base = self.base(repository, settings + spelling + '\n')
                repository.commit({NEW: 'package a;\nclass Added {}\n'})
                with self.assertRaisesRegex(ValueError, f'Unknown module for changed source: {NEW}'):
                    repository.select(base)

    def test_a_bundle_whose_name_is_only_part_of_a_built_name_is_not_built(self):
        for name in ('sirix-gui-next', 'old-sirix-gui', 'sirix-gui2', 'xsirix-gui', 'sirix-gui_b'):
            with self.subTest(built=name):
                manifest, code, _, _, _ = self.analysed(
                    {GUI: 'package org.sirix.gui;\nclass View {}\n'},
                    SETTINGS + f"include(':x'); project(':x').projectDir = file('bundles/{name}')\n")
                self.assertEqual((code, manifest['not_built']), (0, [GUI]))

    def test_a_settings_file_that_names_its_bundles_in_another_spelling_can_be_read(self):
        manifest, code, _, _, _ = self.analysed(
            self.UNBUILT_EDIT, "include 'bundles:sirix-core', 'bundles:sirix-query'\n")
        self.assertEqual((code, manifest['not_built']), (0, [DISTRIBUTED, GUI]))

    def test_the_summary_that_lists_a_changed_main_source_does_not_deny_the_change(self):
        _, _, _, _, summary = self.analysed(self.UNBUILT_EDIT)
        self.assertIn(f'- {GUI}\n', plain(summary))
        self.assertNotRegex(summary, 'No changed main Java/Kotlin code(?! to mutate)')

    def test_a_settings_file_that_cannot_be_read_fails_selection(self):
        cases = {'missing': None, 'not UTF-8': b"project(':a').projectDir = file('bundles/\xe4')\n",
                 'no bundle': "include(':sirix-core')\nproject(':tool').projectDir = file('tools/x')\n",
                 'empty': ''}
        for name, settings in cases.items():
            with self.subTest(settings=name), history() as repository:
                base = self.base(repository)
                if settings is None:
                    repository.git('rm', '-q', '--', 'settings.gradle')
                else:
                    repository.write({'settings.gradle': settings})
                repository.commit({GUI: 'package org.sirix.gui;\nclass View {}\n'})
                with self.assertRaisesRegex(ValueError, 'settings.gradle'):
                    repository.select(base)

    def test_the_summary_says_how_many_it_left_out_and_the_results_keep_all(self):
        paths = [f'bundles/sirix-gui/src/main/java/a/View{number:03}.java'
                 for number in range(mutation.SUMMARY_MUTANT_LIMIT + 1)]
        _, code, _, results, summary = self.analysed({path: 'class A { }\n' for path in paths})
        self.assertEqual((code, results['not_built']), (0, paths))
        self.assertIn(f'- {paths[-2]}\n', plain(summary))
        self.assertNotIn(paths[-1], plain(summary))
        self.assertIn('- and 1 more; see `results.json`.', summary)

    def test_a_list_at_the_limit_is_complete_and_claims_nothing_left_out(self):
        paths = [f'bundles/sirix-gui/src/main/java/a/View{number:03}.java'
                 for number in range(mutation.SUMMARY_MUTANT_LIMIT)]
        _, _, _, results, summary = self.analysed({path: 'class A { }\n' for path in paths})
        self.assertEqual(results['not_built'], paths)
        self.assertIn(f'- {paths[-1]}\n', plain(summary))
        self.assertNotIn('more; see', summary)

    def test_the_results_of_a_run_killed_between_modules_already_list_them(self):
        # CI uploads whatever a killed job wrote, so the listing cannot wait for the last module.
        with history() as repository:
            base = self.base(repository, modules=(CORE, QUERY))
            repository.commit({CORE + FOO: 'package a;\nclass Foo { int x = 2; }\n',
                               **self.QUERY_EDIT, **self.UNBUILT_EDIT})
            code, commands, _, _ = repository.run(base)
        self.assertEqual((code, sorted(commands), len(repository.interim)),
                         (0, ['sirix-core', 'sirix-query'], 1))
        results, summary = repository.interim[0]
        self.assertEqual(results['not_built'], [DISTRIBUTED, GUI])
        self.assertIn(f'- {GUI}\n', plain(summary))

    def test_the_scheduled_report_lists_the_same_paths(self):
        with history() as repository:
            base = self.base(repository)
            repository.commit({**self.QUERY_EDIT, **self.UNBUILT_EDIT})
            output = repository.root.parent / 'scheduled'
            output.mkdir()
            with patch.object(mutation, 'window_base', return_value=base), \
                 patch.object(mutation, 'execute', return_value=0):
                self.assertEqual(mutation.full_scope(repository.root, output, 30, 7), 0)
            selection = json.loads((output / 'selection.json').read_text())
            results = json.loads((output / 'results.json').read_text())
            summary = (output / 'summary.md').read_text()
        self.assertEqual(selection['modules'], {'sirix-query': [FOO]})
        self.assertEqual((selection['not_built'], results['not_built']),
                         ([DISTRIBUTED, GUI], [DISTRIBUTED, GUI]))
        self.assertIn(f'- {GUI}\n', plain(summary))


if __name__ == '__main__':
    unittest.main()
