"""Behavioural contracts for the documentation index check. See docs/README.md and DOC-101 to DOC-106
in .github/scripts/docs_index.py."""
import contextlib
import importlib.util
import io
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / 'docs_index.py'
SPEC = importlib.util.spec_from_file_location('docs_index', SCRIPT)
docs_index = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(docs_index)


class Workspace:
    """A temporary repository with a docs directory and the index it holds."""

    def __init__(self, index, files=(), extra=()):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.docs = self.root / 'docs'
        self.docs.mkdir()
        (self.docs / 'README.md').write_text(index, encoding='utf-8')
        for name in files:
            self.write(name)
        for name in extra:
            (self.root / name).write_text('outside the docs directory', encoding='utf-8')

    def write(self, name, text='# Document\n'):
        path = self.docs / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding='utf-8')
        return path

    def run(self, *arguments):
        stdout, stderr = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            try:
                code = docs_index.main(['check', '--docs', str(self.docs), *arguments])
            except SystemExit as exit_request:
                code = exit_request.code
        return code, stdout.getvalue(), stderr.getvalue()

    def close(self):
        self.temporary.cleanup()


class DocsIndexTest(unittest.TestCase):
    def workspace(self, index, files=(), extra=()):
        workspace = Workspace(index, files, extra)
        self.addCleanup(workspace.close)
        return workspace


class DocumentsAreFound(DocsIndexTest):
    """DOC-101: every markdown document under docs/, at any depth, is checked."""

    def test_documents_at_any_depth_are_reported_when_unlisted(self):
        workspace = self.workspace('# Index\n', files=['top.md', 'nested/one.md', 'nested/deep/two.md'])
        code, out, _ = workspace.run()
        self.assertEqual(1, code)
        self.assertIn('docs/top.md', out)
        self.assertIn('docs/nested/one.md', out)
        self.assertIn('docs/nested/deep/two.md', out)

    def test_files_that_are_not_markdown_are_not_documents(self):
        workspace = self.workspace(
            '# Index\n\n[top](top.md)\n', files=['top.md', 'chart.json', 'notes.txt']
        )
        code, out, _ = workspace.run()
        self.assertEqual(0, code, out)

    def test_the_index_does_not_have_to_list_itself(self):
        workspace = self.workspace('# Index\n\nNo documents here yet.\n')
        code, _, _ = workspace.run()
        self.assertEqual(0, code)


class LinksListDocuments(DocsIndexTest):
    """DOC-102: a document is listed when the index links it, resolved against the index."""

    def test_a_file_link_lists_the_document(self):
        workspace = self.workspace('# Index\n\n| [Top](top.md) |\n', files=['top.md'])
        code, _, _ = workspace.run()
        self.assertEqual(0, code)

    def test_a_fragment_and_query_are_not_part_of_the_path(self):
        workspace = self.workspace(
            '# Index\n\n[a](top.md#section)\n\n[b](top.md?plain=1)\n', files=['top.md']
        )
        code, _, _ = workspace.run()
        self.assertEqual(0, code)

    def test_percent_encoding_is_decoded(self):
        workspace = self.workspace('# Index\n\n[a](Bulk%20import.md)\n', files=['Bulk import.md'])
        code, _, _ = workspace.run()
        self.assertEqual(0, code)

    def test_a_link_title_is_not_part_of_the_path(self):
        workspace = self.workspace('# Index\n\n[a](top.md "the title")\n', files=['top.md'])
        code, _, _ = workspace.run()
        self.assertEqual(0, code)

    def test_a_link_into_a_subdirectory_resolves_against_the_index(self):
        workspace = self.workspace('# Index\n\n[a](nested/one.md)\n', files=['nested/one.md'])
        code, _, _ = workspace.run()
        self.assertEqual(0, code)

    def test_a_web_link_lists_nothing(self):
        workspace = self.workspace(
            '# Index\n\n[a](https://example.com/top.md)\n', files=['top.md']
        )
        code, out, _ = workspace.run()
        self.assertEqual(1, code)
        self.assertIn('docs/top.md', out)

    def test_a_plain_mention_lists_nothing(self):
        workspace = self.workspace('# Index\n\nSee top.md for the guide.\n', files=['top.md'])
        code, out, _ = workspace.run()
        self.assertEqual(1, code)
        self.assertIn('docs/top.md', out)


class DirectoryLinksListTheirDocuments(DocsIndexTest):
    """DOC-103: a link to a directory lists every document under it."""

    def test_a_directory_link_covers_its_documents(self):
        workspace = self.workspace(
            '# Index\n\n[archive](archive/)\n',
            files=['archive/2026/one.md', 'archive/2026/two.md', 'archive/nested/deep.md'],
        )
        code, out, _ = workspace.run()
        self.assertEqual(0, code, out)

    def test_a_directory_link_without_the_trailing_slash_covers_too(self):
        workspace = self.workspace('# Index\n\n[archive](archive)\n', files=['archive/one.md'])
        code, _, _ = workspace.run()
        self.assertEqual(0, code)

    def test_a_directory_link_leaves_documents_outside_it_unlisted(self):
        workspace = self.workspace(
            '# Index\n\n[archive](archive/)\n', files=['archive/one.md', 'elsewhere/two.md']
        )
        code, out, _ = workspace.run()
        self.assertEqual(1, code)
        self.assertIn('docs/elsewhere/two.md', out)
        self.assertNotIn('docs/archive/one.md', out)


class StaleLinksFail(DocsIndexTest):
    """DOC-104: a link inside docs/ that points at nothing fails the check."""

    def test_a_link_to_a_missing_document_fails(self):
        workspace = self.workspace('# Index\n\n[gone](GONE.md)\n')
        code, out, _ = workspace.run()
        self.assertEqual(1, code)
        self.assertIn('docs/GONE.md', out)
        self.assertIn('point at nothing', out)

    def test_a_link_to_a_missing_non_markdown_file_fails(self):
        workspace = self.workspace('# Index\n\n[data](bench/results.csv)\n')
        code, out, _ = workspace.run()
        self.assertEqual(1, code)
        self.assertIn('docs/bench/results.csv', out)

    def test_a_link_that_exists_does_not_fail(self):
        workspace = self.workspace('# Index\n\n[data](bench/results.csv)\n')
        workspace.write('bench/results.csv', 'a,b\n')
        code, _, _ = workspace.run()
        self.assertEqual(0, code)

    def test_a_link_outside_the_docs_directory_is_not_checked(self):
        workspace = self.workspace('# Index\n\n[project](../README.md)\n', extra=['README.md'])
        code, _, _ = workspace.run()
        self.assertEqual(0, code)

    def test_a_missing_link_outside_the_docs_directory_is_not_checked(self):
        workspace = self.workspace('# Index\n\n[project](../MISSING.md)\n')
        code, _, _ = workspace.run()
        self.assertEqual(0, code)


class FailsClosed(DocsIndexTest):
    """DOC-105: a missing directory, index or decodable index fails with the cause named."""

    def test_a_missing_docs_directory_fails(self):
        workspace = self.workspace('# Index\n')
        missing = workspace.docs / 'not-there'
        with contextlib.redirect_stderr(io.StringIO()) as stderr:
            code = docs_index.main(['check', '--docs', str(missing)])
        self.assertEqual(2, code)
        self.assertIn('docs directory not found', stderr.getvalue())

    def test_a_missing_index_fails(self):
        workspace = self.workspace('# Index\n')
        (workspace.docs / 'README.md').unlink()
        with contextlib.redirect_stderr(io.StringIO()) as stderr:
            code = docs_index.main(['check', '--docs', str(workspace.docs)])
        self.assertEqual(2, code)
        self.assertIn('docs index not found', stderr.getvalue())

    def test_an_undecodable_index_fails(self):
        workspace = self.workspace('# Index\n')
        (workspace.docs / 'README.md').write_bytes(b'\xff\xfe\x00broken')
        with contextlib.redirect_stderr(io.StringIO()) as stderr:
            code = docs_index.main(['check', '--docs', str(workspace.docs)])
        self.assertEqual(2, code)
        self.assertIn('utf-8', stderr.getvalue())

    def test_a_missing_subcommand_is_refused(self):
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as raised:
                docs_index.main([])
        self.assertEqual(2, raised.exception.code)

    def test_an_unknown_subcommand_is_refused(self):
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as raised:
                docs_index.main(['verify'])
        self.assertEqual(2, raised.exception.code)


class WhatTheResultSays(DocsIndexTest):
    """DOC-106: the output names what was seen, and every path is repository-relative."""

    def test_the_summary_counts_documents(self):
        workspace = self.workspace('# Index\n\n[a](top.md)\n', files=['top.md', 'other.md'])
        code, out, _ = workspace.run()
        self.assertEqual(1, code)
        self.assertIn('docs index: 2 document(s), 1 listed, 1 unlisted, 0 stale link(s)', out)

    def test_a_complete_index_says_so(self):
        workspace = self.workspace('# Index\n\n[a](top.md)\n', files=['top.md'])
        code, out, _ = workspace.run()
        self.assertEqual(0, code)
        self.assertIn('docs index: 1 document(s), 1 listed, 0 unlisted, 0 stale link(s)', out)

    def test_unlisted_paths_are_repository_relative(self):
        workspace = self.workspace('# Index\n', files=['top.md'])
        _, out, _ = workspace.run()
        self.assertIn('  docs/top.md', out)
        self.assertNotIn(str(workspace.root), out)

    def test_an_unlisted_document_says_how_to_list_it(self):
        workspace = self.workspace('# Index\n', files=['top.md'])
        _, out, _ = workspace.run()
        self.assertIn('not listed in docs/README.md', out)
        self.assertIn('Add each one to docs/README.md', out)


if __name__ == '__main__':
    unittest.main()
