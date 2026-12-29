"""Behavioral contracts of the guard for the frozen stores: FMT-408 in spec/FMT-disk-format.md."""
import contextlib
import hashlib
import importlib.util
import io
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

SCRIPT = Path(__file__).resolve().parents[1] / 'frozen_corpus.py'
SPEC = importlib.util.spec_from_file_location('frozen_corpus', SCRIPT)
frozen_corpus = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(frozen_corpus)

# Written out: the guard is worthless when it watches another directory than the freeze writes to.
CORPUS = 'bundles/sirix-core/src/test/resources/format/corpus'


# @Verifies("FMT-408")
class FrozenCorpusTest(unittest.TestCase):

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.git('init', '-q', '-b', 'main')
        self.git('config', 'user.name', 'test')
        self.git('config', 'user.email', 'test@example.invalid')
        self.git('config', 'commit.gpgsign', 'false')
        self.write('README.md', b'A repository\n')

    def git(self, *arguments):
        return subprocess.run(['git', *arguments], cwd=self.root, check=True, capture_output=True,
                              text=True).stdout.strip()

    def write(self, name, content):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)

    def commit(self):
        self.git('add', '-A')
        self.git('commit', '-q', '-m', 'a change')
        return self.git('rev-parse', 'HEAD')

    def freeze(self, release, **files):
        """A release directory as the freeze writes it."""
        for name, content in files.items():
            self.write('%s/%s/%s.zip' % (CORPUS, release, name), content)
        self.sums(release, {name + '.zip': content for name, content in files.items()})

    def sums(self, release, files):
        self.write('%s/%s/SHA256SUMS' % (CORPUS, release), ''.join(
            '%s  %s\n' % (hashlib.sha256(content).hexdigest(), name)
            for name, content in sorted(files.items())).encode())

    def check(self, base):
        """The exit status and the lines of a run."""
        output = io.StringIO()
        with mock.patch.dict(os.environ, {'BASE_SHA': base}), \
                contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
            status = frozen_corpus.main(['check', '--root', str(self.root)])
        return status, output.getvalue().splitlines()

    def test_a_repository_without_a_corpus_passes(self):
        base = self.commit()
        self.write('README.md', b'Another text\n')
        self.commit()
        self.assertEqual((0, ['No frozen file changed.']), self.check(base))

    def test_the_freeze_of_a_release_passes(self):
        base = self.commit()
        self.freeze('1.0', store=b'one')
        frozen = self.commit()
        self.assertEqual(0, self.check(base)[0])
        self.freeze('1.1', later=b'two')
        self.commit()
        self.assertEqual(0, self.check(frozen)[0])

    def test_a_changed_archive_is_refused_even_with_a_new_digest(self):
        self.freeze('1.0', store=b'one')
        base = self.commit()
        self.freeze('1.0', store=b'two')
        self.commit()
        self.assertEqual((1, ['%s/1.0/SHA256SUMS: a frozen file is never changed (M)' % CORPUS,
                              '%s/1.0/store.zip: a frozen file is never changed (M)' % CORPUS]),
                         self.check(base))

    def test_an_added_archive_is_refused(self):
        self.freeze('1.0', store=b'one')
        base = self.commit()
        self.freeze('1.0', store=b'one', another=b'two')
        self.commit()
        status, lines = self.check(base)
        self.assertEqual(1, status)
        self.assertIn('%s/1.0/another.zip: a frozen file is never changed (A)' % CORPUS, lines)

    def test_a_removed_release_is_refused(self):
        self.freeze('1.0', store=b'one')
        base = self.commit()
        self.git('rm', '-r', '-q', CORPUS)
        self.commit()
        status, lines = self.check(base)
        self.assertEqual(1, status)
        self.assertEqual(2, len(lines))

    def test_a_renamed_file_and_a_renamed_release_are_refused(self):
        self.freeze('1.0', store=b'one')
        base = self.commit()
        self.git('mv', CORPUS + '/1.0', CORPUS + '/1.1')
        self.commit()
        status, lines = self.check(base)
        self.assertEqual(1, status)
        self.assertIn('%s/1.0/store.zip: a frozen file is never changed (D)' % CORPUS, lines)

    def test_a_file_that_became_a_link_is_refused(self):
        self.freeze('1.0', store=b'one')
        base = self.commit()
        path = self.root / CORPUS / '1.0' / 'store.zip'
        (self.root / 'elsewhere.zip').write_bytes(b'one')
        path.unlink()
        path.symlink_to(self.root / 'elsewhere.zip')
        self.commit()
        self.assertEqual((1, ['%s/1.0/store.zip: a frozen file is never changed (T)' % CORPUS]),
                         self.check(base))

    def test_a_branch_from_before_the_freeze_is_not_blamed_for_it(self):
        self.commit()
        self.git('checkout', '-q', '-b', 'topic')
        self.write('topic.txt', b'a topic\n')
        self.commit()
        self.git('checkout', '-q', 'main')
        self.freeze('1.0', store=b'one')
        base = self.commit()
        self.git('checkout', '-q', 'topic')
        self.assertEqual(0, self.check(base)[0])
        self.git('merge', '-q', '--no-edit', 'main')
        self.assertEqual(0, self.check(base)[0])

    def test_a_directory_that_does_not_match_its_list_is_refused(self):
        base = self.commit()
        self.freeze('1.0', changed=b'one', missing=b'two')
        self.write(CORPUS + '/1.0/changed.zip', b'other')
        self.write(CORPUS + '/1.0/below/unlisted.zip', b'three')
        (self.root / CORPUS / '1.0' / 'missing.zip').unlink()
        self.commit()
        self.assertEqual((1, ['%s/1.0/below/unlisted.zip: is not listed' % CORPUS,
                              '%s/1.0/changed.zip: does not have the listed digest' % CORPUS,
                              '%s/1.0/missing.zip: is listed and missing' % CORPUS]),
                         self.check(base))

    def test_a_list_that_is_missing_or_unusable_is_refused(self):
        base = self.commit()
        self.write(CORPUS + '/1.0/store.zip', b'one')
        self.freeze('1.1', store=b'one')
        sums = self.root / CORPUS / '1.1' / 'SHA256SUMS'
        sums.write_bytes(sums.read_bytes() * 2 + b'no digest\n')
        self.commit()
        status, lines = self.check(base)
        self.assertEqual(1, status)
        self.assertEqual('%s/1.0: has no SHA256SUMS' % CORPUS, lines[0])
        self.assertEqual(3, len(lines))
        # Each names the file and shows the line: a digest listed twice, and a line that is none.
        for line in lines[1:]:
            self.assertTrue(line.startswith('%s/1.1/SHA256SUMS: ' % CORPUS), line)
        self.assertIn("  store.zip'", lines[1])
        self.assertIn("'no digest'", lines[2])

    def test_a_note_beside_the_releases_may_change(self):
        self.freeze('1.0', store=b'one')
        self.write(CORPUS + '/README.md', b'one\n')
        base = self.commit()
        self.write(CORPUS + '/README.md', b'two\n')
        self.commit()
        self.assertEqual(0, self.check(base)[0])

    def test_a_file_beside_the_corpus_may_change(self):
        self.freeze('1.0', store=b'one')
        self.write('bundles/sirix-core/build.gradle', b'one\n')
        self.write(CORPUS + '-notes/1.0/a.txt', b'one\n')
        base = self.commit()
        self.write('bundles/sirix-core/build.gradle', b'two\n')
        self.write(CORPUS + '-notes/1.0/a.txt', b'two\n')
        self.commit()
        self.assertEqual(0, self.check(base)[0])

    def test_an_added_file_with_an_unusual_name_is_refused(self):
        self.freeze('1.0', store=b'one')
        base = self.commit()
        for name in ('stor\u00e9.zip', 'two\tparts.zip'):
            self.write('%s/1.0/%s' % (CORPUS, name), b'two')
        self.commit()
        lines = self.check(base)[1]
        self.assertIn('%s/1.0/stor\u00e9.zip: a frozen file is never changed (A)' % CORPUS, lines)
        self.assertIn('%s/1.0/two\tparts.zip: a frozen file is never changed (A)' % CORPUS, lines)

    def test_the_command_judges_the_directory_it_runs_in(self):
        self.freeze('1.0', store=b'one')
        base = self.commit()
        self.freeze('1.0', store=b'two')
        self.commit()
        with mock.patch.dict(os.environ, {'BASE_SHA': base}), \
                contextlib.chdir(self.root), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(1, frozen_corpus.main(['check']))

    def test_a_command_line_without_a_command_is_refused(self):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as refused:
            frozen_corpus.main([])
        self.assertEqual(2, refused.exception.code)

    def test_a_base_that_does_not_exist_is_an_error(self):
        self.commit()
        with self.assertRaises(subprocess.CalledProcessError):
            self.check('0' * 40)

    def test_invalid_base_ids_are_refused_before_starting_any_process(self):
        # FMT-408 defines the accepted ID form, independently of Git's ref parser.
        # Reject accepting a branch/abbreviation or allowing a partial regex match.
        invalid = (None, 'main', 'abcdef0', '-' + 'a' * 39, 'a' * 40 + '\n',
                   'ABCDEF0123' * 4, '', 'a' * 39, 'a' * 41, 'g' * 40)
        for value in invalid:
            with self.subTest(value=value):
                error = io.StringIO()
                with mock.patch.dict(os.environ), \
                        mock.patch.object(subprocess, 'Popen',
                                       side_effect=AssertionError('invalid base started a process')) as process, \
                        contextlib.redirect_stderr(error), \
                        self.assertRaises(SystemExit) as refused:
                    if value is None:
                        os.environ.pop('BASE_SHA', None)
                    else:
                        os.environ['BASE_SHA'] = value
                    frozen_corpus.main(['check', '--root', str(self.root)])
                self.assertEqual(2, refused.exception.code)
                self.assertIn('BASE_SHA', error.getvalue())
                self.assertIn('40 lower-case hexadecimal digits', error.getvalue())
                process.assert_not_called()

    def test_full_base_id_from_environment_works_as_a_command(self):
        base = self.commit()
        self.write('README.md', b'A changed repository\n')
        self.commit()
        result = subprocess.run([sys.executable, str(SCRIPT), 'check'], cwd=self.root,
                                env={**os.environ, 'BASE_SHA': base}, capture_output=True, text=True)
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual('No frozen file changed.\n', result.stdout)

    def test_the_removed_base_option_is_refused(self):
        base = self.commit()
        for arguments in (['--base-sha', base], ['--base-sha=' + base]):
            with self.subTest(arguments=arguments), \
                    mock.patch.dict(os.environ, {'BASE_SHA': base}), \
                    mock.patch.object(subprocess, 'Popen') as process, \
                    contextlib.redirect_stderr(io.StringIO()), \
                    self.assertRaises(SystemExit) as refused:
                frozen_corpus.main(['check', *arguments, '--root', str(self.root)])
            self.assertEqual(2, refused.exception.code)
            process.assert_not_called()


if __name__ == '__main__':
    unittest.main()
