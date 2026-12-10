"""Behavioral contracts of the private-text gate, one class per requirement ID.

The requirements are PTG-101 to PTG-109 in the module docstring of
`.github/scripts/private_text_gate.py`.

Every fixture that must trip a rule is assembled from parts at run time rather than written as a
literal, so no tracked line of this suite is itself the private text the gate refuses, and the
suite cannot fail the gate it tests.
"""
import contextlib
import importlib.util
import io
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

SCRIPT = Path(__file__).resolve().parents[1] / 'private_text_gate.py'
SPEC = importlib.util.spec_from_file_location('private_text_gate', SCRIPT)
gate = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(gate)

REPO_ROOT = Path(__file__).resolve().parents[3]

POSIX_HOME = '/%s/' % 'home'
POSIX_USERS = '/%s/' % 'Users'
WINDOWS_USERS = '%s%s%s' % (chr(92), 'Users', chr(92))
NAME = 'somebody'
HOME_PATH = POSIX_HOME + NAME
USERS_PATH = POSIX_USERS + NAME
WINDOWS_PATH = WINDOWS_USERS + NAME
# Synthetic vocabulary: the shipped list is exercised against PTG-109, which reads the real file.
TERM = 'foobar'
# A term a maintainer writes as two words; the loader normalizes it to one.
SPACED_SOURCE = 'flagged word'
SPACED_TERM = 'flaggedword'
TERMS_FILE_TEXT = '# a comment\n\n%s\n%s\n' % (TERM, SPACED_SOURCE)


def run_cli(root, *arguments):
    """Exercise main with the script installed in a fixture repository, independent of cwd."""
    script = root / '.github' / 'scripts' / SCRIPT.name
    with patch.object(gate, '__file__', str(script)):
        try:
            return gate.main(list(arguments))
        except SystemExit as error:
            return error.code


class Scanning(unittest.TestCase):
    """Helpers for the rules that need no repository."""

    def hits(self, text, terms=(TERM,), path='file.txt', number=7):
        return gate.scan_line(path, number, text, terms)

    def rules(self, text, terms=(TERM,)):
        return [hit.rule for hit in self.hits(text, terms)]


class AbsoluteUserPaths(Scanning):
    """PTG-101: an added line holding an absolute user directory and a name."""

    def test_each_user_root_is_refused(self):
        for path in (HOME_PATH, USERS_PATH, WINDOWS_PATH):
            with self.subTest(path=path):
                found = self.hits('the report is at %s/out.html' % path)
                self.assertEqual([gate.PATH_RULE], [hit.rule for hit in found])
                self.assertEqual([path], [hit.token for hit in found])

    def test_a_file_url_pointing_at_a_user_directory_is_refused(self):
        found = self.hits('report = "file://%s/report/index.html"' % HOME_PATH)
        self.assertEqual([(gate.PATH_RULE, HOME_PATH)],
                         [(hit.rule, hit.token) for hit in found])

    def test_a_windows_user_directory_under_a_drive_letter_is_refused(self):
        found = self.hits('C:%s/project' % WINDOWS_PATH)
        self.assertEqual([WINDOWS_PATH], [hit.token for hit in found])

    def test_the_lower_case_windows_spelling_is_refused(self):
        found = self.hits('C:%susers%s%s' % (chr(92), chr(92), NAME))
        self.assertEqual([gate.PATH_RULE], [hit.rule for hit in found])

    def test_a_name_in_angle_brackets_is_a_placeholder_not_a_path(self):
        for root in (POSIX_HOME, POSIX_USERS, WINDOWS_USERS):
            with self.subTest(root=root):
                self.assertEqual([], self.hits('%s<name>/project' % root))

    def test_a_root_without_a_name_is_not_a_path(self):
        for root in (POSIX_HOME, POSIX_USERS):
            with self.subTest(root=root):
                self.assertEqual([], self.hits('paths under %s are refused' % root))

    def test_a_web_url_whose_path_contains_the_segment_is_not_a_user_directory(self):
        self.assertEqual([], self.hits('https://example.invalid%spage/' % POSIX_HOME))

    def test_a_relative_path_ending_in_the_segment_is_not_a_user_directory(self):
        for prefix in ('cache', 'var', 'x.y', 'a~b', 'a-b', 'a_b'):
            with self.subTest(prefix=prefix):
                self.assertEqual([], self.hits('%s%s%s' % (prefix, POSIX_HOME, NAME)))

    def test_a_quoted_or_assigned_path_is_still_a_path(self):
        for template in ('"%s"', "'%s'", '--out=%s', '(%s)', '[%s]', 'see: %s', 'at %s'):
            with self.subTest(template=template):
                self.assertEqual([gate.PATH_RULE], self.rules(template % HOME_PATH))

    def test_several_paths_in_one_line_are_each_reported(self):
        found = self.hits('%s and %s' % (HOME_PATH, USERS_PATH))
        self.assertEqual([HOME_PATH, USERS_PATH], [hit.token for hit in found])

    def test_the_token_stops_at_the_name_and_never_carries_the_line(self):
        found = self.hits('%s/secret/project/Main.java is mine' % HOME_PATH)
        self.assertEqual([HOME_PATH], [hit.token for hit in found])

    def test_the_hit_carries_the_path_and_the_line_number(self):
        found = self.hits(HOME_PATH, path='docs/NOTES.md', number=42)
        self.assertEqual([('docs/NOTES.md', 42)], [(hit.path, hit.line) for hit in found])


class NewDataFiles(unittest.TestCase):
    """PTG-102: a file the change adds under the top-level data directory."""

    def test_a_file_under_the_top_level_data_directory_is_refused(self):
        self.assertTrue(gate.under_data_directory('%s/task/report.md' % gate.DATA_DIRECTORY))

    def test_a_nested_directory_of_the_same_name_is_not_the_top_level_one(self):
        for path in ('bundles/%s/x.md' % gate.DATA_DIRECTORY,
                     'docs/%s/x.md' % gate.DATA_DIRECTORY):
            with self.subTest(path=path):
                self.assertFalse(gate.under_data_directory(path))

    def test_a_longer_first_component_is_not_the_data_directory(self):
        for first in ('database', 'datasets', 'data-files', 'dat'):
            with self.subTest(first=first):
                self.assertFalse(gate.under_data_directory('%s/x.md' % first))

    def test_a_top_level_file_of_that_name_is_not_a_directory(self):
        self.assertFalse(gate.under_data_directory(gate.DATA_DIRECTORY))


class Vocabulary(Scanning):
    """PTG-103: the tracked term list, matched after normalization."""

    def test_the_term_itself_is_refused(self):
        found = self.hits('a %s line' % TERM)
        self.assertEqual([(gate.TERM_RULE, TERM)], [(hit.rule, hit.token) for hit in found])

    def test_normalization_matches_separated_and_capitalized_spellings(self):
        for spelling in ('Foo-Bar', 'foo_bar', 'FOOBAR', 'foo.bar', 'Foo/Bar', 'f-o-o-b-a-r'):
            with self.subTest(spelling=spelling):
                self.assertEqual([gate.TERM_RULE], self.rules('name: %s' % spelling))

    def test_whitespace_is_no_boundary_so_the_words_apart_match_too(self):
        for spelling in ('foo bar', 'Foo Bar', 'foo\tbar', 'foo  -  bar', 'f o o b a r'):
            with self.subTest(spelling=spelling):
                self.assertEqual([gate.TERM_RULE], self.rules('a %s line' % spelling))

    def test_a_term_written_as_two_words_normalizes_to_one(self):
        self.assertEqual(SPACED_TERM, gate.normalize(SPACED_SOURCE))
        for spelling in (SPACED_SOURCE, SPACED_SOURCE.upper(), 'Flagged   Word',
                         'flagged-word', SPACED_TERM):
            with self.subTest(spelling=spelling):
                self.assertEqual([gate.TERM_RULE], self.rules('a %s here' % spelling,
                                                              terms=(SPACED_TERM,)))

    def test_a_term_inside_a_longer_word_is_refused(self):
        self.assertEqual([gate.TERM_RULE], self.rules('prefix%ssuffix' % TERM))

    def test_an_unrelated_line_is_clean(self):
        self.assertEqual([], self.hits('a line about storage and revisions'))

    def test_every_matching_term_is_reported_once_in_term_order(self):
        found = self.hits('%s and %s' % (SPACED_SOURCE, TERM), terms=(TERM, SPACED_TERM))
        self.assertEqual([TERM, SPACED_TERM], [hit.token for hit in found])

    def test_normalization_folds_case_and_drops_everything_but_alphanumerics(self):
        for text in ('Foo-Bar', 'foo_bar', 'FOOBAR', '  Foo  \t bar  ', 'f.o.o/b a r',
                     '**foo** _bar_'):
            with self.subTest(text=text):
                self.assertEqual('foobar', gate.normalize(text))
        self.assertEqual('', gate.normalize('-- // --'))
        self.assertEqual('abc123', gate.normalize('a b c 1 2 3'))


class Repository(unittest.TestCase):
    """A fixture repository with the gate installed, driven through the command line."""

    terms_text = TERMS_FILE_TEXT

    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.git('init', '-q', '-b', 'main')
        self.git('config', 'user.email', 'test@example.invalid')
        self.git('config', 'user.name', 'Test')
        self.git('config', 'commit.gpgsign', 'false')
        self.write(gate.TERMS_FILE, self.terms_text)
        self.write('README.md', 'A fixture repository.\n')
        self.commit('base')
        self.base = self.head()

    def git(self, *arguments):
        return subprocess.run(('git', '-C', str(self.root)) + arguments, check=True,
                              capture_output=True, text=True).stdout

    def write(self, path, text):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding='utf-8')
        return target

    def write_bytes(self, path, payload):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)
        return target

    def commit(self, message):
        self.git('add', '-A')
        self.git('commit', '-qm', message)

    def head(self):
        return self.git('rev-parse', 'HEAD').strip()

    def check(self, *extra):
        """Run the check against the fixture base, keeping its output for assertions."""
        stream = io.StringIO()
        with contextlib.redirect_stdout(stream):
            status = run_cli(self.root, 'check', '--base-sha=%s' % self.base, *extra)
        self.output = stream.getvalue()
        return status


class AddedContentOverGit(Repository):
    """PTG-101 to PTG-103 over a real diff: what the change adds is what is scanned."""

    def test_an_added_line_with_a_user_path_fails(self):
        self.write('docs/NOTES.md', 'The report is at %s/out.html\n' % HOME_PATH)
        self.commit('add notes')
        self.assertEqual(1, self.check())
        self.assertIn('docs/NOTES.md:1: %s %s (matched: %s)'
                      % (gate.PATH_RULE, gate.PATH_REASON, HOME_PATH), self.output)

    def test_an_added_line_with_a_term_fails(self):
        self.write('docs/NOTES.md', 'first line\nabout the %s tool\n' % TERM.upper())
        self.commit('add notes')
        self.assertEqual(1, self.check())
        self.assertIn('docs/NOTES.md:2: %s %s (matched: %s)'
                      % (gate.TERM_RULE, gate.TERM_REASON, TERM), self.output)

    def test_an_added_file_under_the_data_directory_fails(self):
        self.write('%s/task/report.md' % gate.DATA_DIRECTORY, 'A clean report.\n')
        self.commit('add task data')
        self.assertEqual(1, self.check())
        self.assertIn('%s/task/report.md:0: %s %s (matched: %s/)'
                      % (gate.DATA_DIRECTORY, gate.DATA_RULE, gate.DATA_REASON,
                         gate.DATA_DIRECTORY), self.output)

    def test_each_added_file_is_scanned_and_reported_under_its_own_path(self):
        self.write('docs/A-CLEAN.md', 'A clean note.\nA second clean line.\n')
        self.write('docs/B-LEAK.md', 'clean\n%s/out.html\n' % HOME_PATH)
        self.write('docs/C-CLEAN.md', 'Another clean note.\n')
        self.commit('add three notes, one of them leaking')
        self.assertEqual(1, self.check())
        self.assertIn('scanned 3 file(s), 5 added line(s), 3 added path(s)', self.output)
        self.assertEqual(1, self.output.count('::error'))
        self.assertIn('docs/B-LEAK.md:2: %s' % gate.PATH_RULE, self.output)

    def test_a_file_whose_name_matches_a_branch_is_still_scanned(self):
        self.write('main', '%s/out.html\n' % HOME_PATH)
        self.commit('add a file named like the branch')
        self.assertEqual(1, self.check())
        self.assertIn('main:1: %s' % gate.PATH_RULE, self.output)

    def test_a_replaced_line_is_added_content(self):
        self.write('docs/NOTES.md', 'first line\nsecond line\nthird line\n')
        self.commit('add a clean note')
        self.base = self.head()
        self.write('docs/NOTES.md',
                   'first line\n%s/out.html\nthird line\n' % HOME_PATH)
        self.commit('replace the second line')
        self.assertEqual(1, self.check())
        self.assertIn('docs/NOTES.md:2: %s' % gate.PATH_RULE, self.output)

    def test_a_renamed_file_is_scanned_at_its_new_path(self):
        self.write('docs/OLD.md', 'clean\n%s/out.html\n' % HOME_PATH)
        self.commit('add a leaking note')
        self.base = self.head()
        self.git('mv', 'docs/OLD.md', 'docs/NEW.md')
        self.commit('rename the note')
        self.assertEqual(1, self.check())
        self.assertIn('docs/NEW.md:2: %s' % gate.PATH_RULE, self.output)

    def test_an_uncommitted_working_tree_is_not_the_pull_request(self):
        self.write('docs/A.md', 'alpha\n')
        self.write('docs/B.md', 'beta\n')
        self.commit('add two clean notes')
        self.base = self.head()
        self.write('docs/A.md', 'alpha\na second clean line\n')
        self.commit('extend the first note')
        # Tracked edits that are not committed: one in the file the range changed, one outside it.
        self.write('docs/A.md', 'alpha\na second clean line\n%s/out.html\n' % HOME_PATH)
        self.write('docs/B.md', 'beta\n%s/out.html\n' % HOME_PATH)
        self.assertEqual(0, self.check())
        self.assertIn('scanned 1 file(s), 1 added line(s), 0 added path(s)', self.output)

    def test_a_file_renamed_into_the_data_directory_is_an_addition(self):
        self.write('notes.md', 'A clean note.\n')
        self.commit('add a note')
        self.base = self.head()
        self.git('mv', 'notes.md', '%s-note.md' % gate.DATA_DIRECTORY)
        self.commit('rename outside the data directory')
        self.assertEqual(0, self.check())
        (self.root / gate.DATA_DIRECTORY).mkdir(exist_ok=True)
        self.git('mv', '%s-note.md' % gate.DATA_DIRECTORY,
                 '%s/note.md' % gate.DATA_DIRECTORY)
        self.commit('rename into the data directory')
        self.assertEqual(1, self.check())
        self.assertIn('%s/note.md:0' % gate.DATA_DIRECTORY, self.output)

    def test_a_clean_change_passes_and_names_what_it_scanned(self):
        self.write('docs/NOTES.md', 'A clean note about revisions.\n')
        self.commit('add notes')
        self.assertEqual(0, self.check())
        self.assertIn('scanned 1 file(s), 1 added line(s), 1 added path(s)', self.output)
        self.assertIn('no private text in the added content', self.output)

    def test_no_change_at_all_scans_nothing_and_says_so(self):
        self.assertEqual(0, self.check())
        self.assertIn('scanned 0 file(s), 0 added line(s), 0 added path(s)', self.output)

    def test_a_modified_file_under_the_data_directory_is_not_an_addition(self):
        self.write('%s/task/report.md' % gate.DATA_DIRECTORY, 'A clean report.\n')
        self.commit('add task data')
        self.base = self.head()
        self.write('%s/task/report.md' % gate.DATA_DIRECTORY, 'A clean report.\nMore.\n')
        self.commit('extend task data')
        self.assertEqual(0, self.check())

    def test_a_deleted_file_is_not_scanned(self):
        self.write('docs/OLD.md', 'The report is at %s/out.html\n' % HOME_PATH)
        self.git('add', '-A')
        self.git('-c', 'core.hooksPath=/dev/null', 'commit', '-qm', 'add a leaking note')
        self.base = self.head()
        (self.root / 'docs' / 'OLD.md').unlink()
        self.commit('delete the leaking note')
        self.assertEqual(0, self.check())


class PullRequestText(Repository):
    """PTG-104: the pull request's own title and body are added text too."""

    def test_a_term_in_the_title_fails_against_the_title_label(self):
        path = self.write('title.txt', 'Add the %s report' % TERM)
        self.assertEqual(1, self.check('--pr-title-file', str(path)))
        self.assertIn('%s:1: %s' % (gate.TITLE_LABEL, gate.TERM_RULE), self.output)

    def test_a_path_in_the_body_fails_against_the_body_label_and_its_line(self):
        path = self.write('body.txt', 'Change\n\nEvidence: %s/out.html\n' % HOME_PATH)
        self.assertEqual(1, self.check('--pr-body-file', str(path)))
        self.assertIn('%s:3: %s' % (gate.BODY_LABEL, gate.PATH_RULE), self.output)

    def test_a_clean_title_and_body_pass(self):
        title = self.write('title.txt', 'Refuse private text in added content')
        body = self.write('body.txt', 'It scans only what the change adds.\n')
        self.assertEqual(0, self.check('--pr-title-file', str(title),
                                       '--pr-body-file', str(body)))

    def test_without_the_options_no_pull_request_text_is_scanned(self):
        self.write('title.txt', 'Add the %s report' % TERM)
        self.commit('add an untracked-looking fixture')
        self.base = self.head()
        self.assertEqual(0, self.check())


class NewContentOnly(Repository):
    """PTG-105: history and untouched lines never fail."""

    def setUp(self):
        super().setUp()
        self.write('docs/HISTORY.md',
                   'The old report is at %s/out.html\nabout the %s tool\n' % (HOME_PATH, TERM))
        self.commit('existing content with private text')
        self.base = self.head()

    def test_an_existing_occurrence_does_not_fail(self):
        self.assertEqual(0, self.check())

    def test_editing_another_line_of_the_same_file_does_not_fail(self):
        path = self.root / 'docs' / 'HISTORY.md'
        path.write_text(path.read_text(encoding='utf-8') + 'A clean new line.\n', encoding='utf-8')
        self.commit('append a clean line')
        self.assertEqual(0, self.check())
        self.assertIn('scanned 1 file(s), 1 added line(s)', self.output)

    def test_removing_a_line_that_holds_private_text_does_not_fail(self):
        path = self.root / 'docs' / 'HISTORY.md'
        path.write_text('about the %s tool\n' % TERM, encoding='utf-8')
        self.commit('drop the path line')
        self.assertEqual(0, self.check())

    def test_re_adding_the_same_line_in_a_new_file_fails(self):
        self.write('docs/COPY.md', 'The old report is at %s/out.html\n' % HOME_PATH)
        self.commit('copy the line into a new file')
        self.assertEqual(1, self.check())
        self.assertIn('docs/COPY.md:1', self.output)


class FailClosed(Repository):
    """PTG-106: input the check cannot scan fails with exit status 2."""

    def test_a_base_that_is_not_a_full_commit_id_is_refused_without_reaching_git(self):
        injected = self.root / 'injected'
        for base in ('HEAD', 'main', self.base[:12], '0' * 39, '0' * 41, 'g' * 40,
                     self.base.upper(), self.base + '\n', self.base + '...HEAD',
                     '--stat', '--output=' + str(injected)):
            with self.subTest(base=base):
                self.base = base
                self.assertEqual(2, self.check())
                self.assertIn('40-character lowercase hexadecimal', self.output)
                self.assertFalse(injected.exists())

    def test_an_unrelated_base_without_a_merge_base_fails_closed(self):
        self.git('checkout', '-q', '--orphan', 'other')
        self.write('other.md', 'An unrelated root commit.\n')
        self.commit('unrelated root')
        unrelated = self.head()
        self.git('checkout', '-q', 'main')
        self.base = unrelated
        self.assertEqual(2, self.check())
        self.assertIn('merge-base', self.output)

    def test_a_missing_term_file_fails_closed(self):
        (self.root / gate.TERMS_FILE).unlink()
        self.commit('remove the term file')
        self.assertEqual(2, self.check())
        self.assertIn('term file', self.output)

    def test_a_term_file_without_a_term_fails_closed(self):
        self.write(gate.TERMS_FILE, '# only a comment\n\n')
        self.commit('empty the term file')
        self.assertEqual(2, self.check())
        self.assertIn('holds no term', self.output)

    def test_a_term_that_normalizes_to_nothing_fails_closed_naming_its_line(self):
        self.write(gate.TERMS_FILE, '# a comment\n%s\n\n---\n' % TERM)
        self.commit('add a punctuation-only term')
        self.assertEqual(2, self.check())
        self.assertIn('alphanumeric', self.output)
        self.assertIn('%s line 4' % gate.TERMS_FILE, self.output)

    def test_a_term_file_that_is_not_utf8_fails_closed(self):
        self.write_bytes(gate.TERMS_FILE, b'caf\xe9\n')
        self.commit('write a latin-1 term file')
        self.assertEqual(2, self.check())
        self.assertIn('not valid UTF-8', self.output)

    def test_a_malformed_allow_list_line_fails_closed_naming_its_line(self):
        for text in ('%s\n' % HOME_PATH, 'docs/NOTES.md\n', '   %s   \n' % TERM,
                     'docs/NOTES.md   \n', 'docs/NOTES.md %s extra\n' % TERM):
            with self.subTest(text=text):
                self.write(gate.ALLOWLIST_FILE, '# a comment\n\n%s' % text)
                self.commit('write a malformed allow list')
                self.assertEqual(2, self.check())
                self.assertIn('<path> <token>', self.output)
                self.assertIn('%s line 3' % gate.ALLOWLIST_FILE, self.output)

    def test_an_unreadable_title_or_body_file_names_which_text_it_was(self):
        for option, label in (('--pr-title-file', gate.TITLE_LABEL),
                              ('--pr-body-file', gate.BODY_LABEL)):
            with self.subTest(option=option):
                self.assertEqual(2, self.check(option, str(self.root / 'absent.txt')))
                self.assertIn('%s: ' % label, self.output)

    def test_a_content_line_that_reads_like_the_binary_marker_is_still_scanned(self):
        marker = '%sa and b%s' % (gate.BINARY_MARKER, gate.BINARY_SUFFIX)
        self.write('docs/NOTES.md', '%s\n%s/out.html\n' % (marker, HOME_PATH))
        self.commit('add a note that quotes the binary marker')
        self.assertEqual(1, self.check())
        self.assertIn('docs/NOTES.md:2: %s' % gate.PATH_RULE, self.output)
        self.assertNotIn('skipped binary file', self.output)

    def test_a_skipped_binary_file_does_not_stop_the_scan_of_the_others(self):
        self.write_bytes('docs/a-image.bin', b'\x00\x01\x02\x00')
        self.write('docs/b-notes.md', '%s/out.html\n' % HOME_PATH)
        self.commit('add a binary file before a leaking note')
        self.assertEqual(1, self.check())
        self.assertIn('skipped binary file docs/a-image.bin', self.output)
        self.assertIn('docs/b-notes.md:1: %s' % gate.PATH_RULE, self.output)

    def test_a_missing_command_or_base_is_refused_by_the_command_line(self):
        for arguments in ((), ('check',)):
            with self.subTest(arguments=arguments):
                self.assertEqual(2, run_cli(self.root, *arguments))

    def test_an_added_file_that_is_not_utf8_fails_closed(self):
        self.write_bytes('docs/LATIN.md', b'caf\xe9 au lait\n')
        self.commit('add a latin-1 file')
        self.assertEqual(2, self.check())
        self.assertIn('not valid UTF-8', self.output)

    def test_a_missing_title_or_body_file_fails_closed(self):
        for option in ('--pr-title-file', '--pr-body-file'):
            with self.subTest(option=option):
                self.assertEqual(2, self.check(option, str(self.root / 'absent.txt')))
                self.assertIn('cannot be read', self.output)

    def test_a_body_file_that_is_not_utf8_fails_closed(self):
        path = self.write_bytes('body.bin', b'caf\xe9\n')
        self.assertEqual(2, self.check('--pr-body-file', str(path)))
        self.assertIn('not valid UTF-8', self.output)

    def test_a_binary_file_is_skipped_explicitly_and_listed(self):
        self.write_bytes('docs/image.bin', b'\x00\x01\x02%s\x00' % HOME_PATH.encode('utf-8'))
        self.commit('add a binary file')
        self.assertEqual(0, self.check())
        self.assertIn('skipped binary file docs/image.bin', self.output)
        self.assertIn('scanned 0 file(s), 0 added line(s), 1 added path(s)', self.output)

    def test_a_binary_file_under_the_data_directory_still_fails_on_its_path(self):
        self.write_bytes('%s/blob.bin' % gate.DATA_DIRECTORY, b'\x00\x01\x02\x00')
        self.commit('add binary task data')
        self.assertEqual(1, self.check())
        self.assertIn('%s/blob.bin:0' % gate.DATA_DIRECTORY, self.output)
        self.assertIn('skipped binary file', self.output)

    def test_a_failing_git_invocation_fails_closed(self):
        with self.assertRaisesRegex(gate.GateError, 'rev-parse'):
            gate._git(self.root, 'rev-parse', '--verify', 'no-such-ref')

    def test_git_output_that_is_not_utf8_fails_closed_on_either_stream(self):
        with patch.object(gate.subprocess, 'run') as run:
            run.return_value = subprocess.CompletedProcess([], 128, b'', b'fatal: caf\xe9')
            with self.assertRaisesRegex(gate.GateError, 'failed with status 128'):
                gate._git(self.root, 'diff')

    def test_a_diff_that_is_not_utf8_fails_closed_naming_the_command(self):
        with self.assertRaisesRegex(gate.GateError, 'not valid UTF-8'):
            with patch.object(gate.subprocess, 'run') as run:
                run.return_value = subprocess.CompletedProcess([], 0, b'caf\xe9', b'')
                gate._git(self.root, 'diff')


class Output(Repository):
    """PTG-107: file, line, rule and the matched token - and nothing else of the line."""

    def test_a_hit_is_described_as_path_line_rule_reason_and_token(self):
        hit = gate.Hit('docs/NOTES.md', 12, gate.PATH_RULE, gate.PATH_REASON, HOME_PATH)
        self.assertEqual('docs/NOTES.md:12: %s %s (matched: %s)'
                         % (gate.PATH_RULE, gate.PATH_REASON, HOME_PATH), gate.describe(hit))

    def test_the_rest_of_the_line_is_never_echoed(self):
        secret = 'a-secret-project-name'
        self.write('docs/NOTES.md', '%s/%s/Main.java\n' % (HOME_PATH, secret))
        self.commit('add notes')
        self.assertEqual(1, self.check())
        self.assertIn(HOME_PATH, self.output)
        self.assertNotIn(secret, self.output)

    def annotations(self):
        """The workflow commands of the output: GitHub reads one only at the start of a line."""
        return [line for line in self.output.split('\n') if line.startswith('::')]

    def test_every_hit_is_also_a_github_annotation_on_its_file_and_line(self):
        self.write('docs/NOTES.md', 'clean\n%s\n' % HOME_PATH)
        self.commit('add notes')
        self.assertEqual(1, self.check())
        self.assertEqual(['::error file=docs/NOTES.md,line=2::docs/NOTES.md:2: %s %s (matched: %s)'
                          % (gate.PATH_RULE, gate.PATH_REASON, HOME_PATH)], self.annotations())

    def test_a_path_rule_annotates_the_first_line_of_the_file_it_names(self):
        self.write('%s/task/report.md' % gate.DATA_DIRECTORY, 'A clean report.\n')
        self.commit('add task data')
        self.assertEqual(1, self.check())
        self.assertEqual(1, len(self.annotations()))
        self.assertTrue(self.annotations()[0].startswith(
            '::error file=%s/task/report.md,line=1::' % gate.DATA_DIRECTORY),
            self.annotations())

    def test_a_refusal_the_check_cannot_scan_is_annotated_too(self):
        self.write(gate.TERMS_FILE, '# only a comment\n')
        self.commit('empty the term file')
        self.assertEqual(2, self.check())
        self.assertEqual(1, len(self.annotations()))
        self.assertTrue(self.annotations()[0].startswith('::error::'), self.annotations())

    def test_the_reported_line_is_the_new_file_line_of_an_addition_inside_a_file(self):
        self.write('docs/NOTES.md', ''.join('line %d\n' % number for number in range(1, 21)))
        self.commit('add a long clean note')
        self.base = self.head()
        lines = (self.root / 'docs' / 'NOTES.md').read_text(encoding='utf-8').split('\n')
        lines.insert(11, 'the report is at %s/out.html' % HOME_PATH)
        self.write('docs/NOTES.md', '\n'.join(lines))
        self.commit('insert a leaking line in the middle')
        self.assertEqual(1, self.check())
        self.assertIn('docs/NOTES.md:12: %s' % gate.PATH_RULE, self.output)
        self.assertIn('scanned 1 file(s), 1 added line(s)', self.output)

    def test_the_remedy_names_the_allow_list_and_the_documented_rules(self):
        self.write('docs/NOTES.md', '%s\n' % HOME_PATH)
        self.commit('add notes')
        self.assertEqual(1, self.check())
        self.assertIn(gate.ALLOWLIST_FILE, self.output)
        self.assertIn('docs/VERIFICATION.md#private-text-gate', self.output)


class AllowListAndRuleFiles(Repository):
    """PTG-108: an exact pair is the only escape, and the rule files are not content."""

    def leak(self, path='docs/NOTES.md'):
        self.write(path, '%s/out.html\n' % HOME_PATH)
        self.commit('add a leaking note')

    def test_an_exact_pair_suppresses_exactly_that_hit(self):
        self.leak()
        self.write(gate.ALLOWLIST_FILE, 'docs/NOTES.md %s\n' % HOME_PATH)
        self.commit('allow the one occurrence')
        self.assertEqual(0, self.check())

    def test_a_comment_and_a_blank_line_are_ignored_in_the_allow_list(self):
        self.leak()
        self.write(gate.ALLOWLIST_FILE,
                   '# why this is allowed\n\ndocs/NOTES.md %s\n' % HOME_PATH)
        self.commit('allow the one occurrence with a comment')
        self.assertEqual(0, self.check())

    def test_an_indented_comment_is_neither_a_term_nor_an_entry(self):
        note = 'notes about the list'
        self.write(gate.TERMS_FILE, '   # %s\n%s\n' % (note, TERM))
        self.write(gate.ALLOWLIST_FILE, '   # %s\n' % note)
        self.write('docs/NOTES.md', 'a line that holds %s and nothing private\n' % note)
        self.commit('indent the comments of both rule files')
        self.assertEqual(0, self.check())
        self.assertNotIn('which nothing in this change matched', self.output)

    def test_a_term_written_as_two_words_is_allowed_by_its_normalized_token(self):
        self.write(gate.TERMS_FILE, '%s\n' % SPACED_SOURCE)
        self.write('docs/NOTES.md', 'about a %s here\n' % SPACED_SOURCE)
        self.commit('add a line with the term written as two words')
        self.assertEqual(1, self.check())
        self.assertIn('(matched: %s)' % SPACED_TERM, self.output)
        self.write(gate.ALLOWLIST_FILE, 'docs/NOTES.md %s\n' % SPACED_TERM)
        self.commit('allow that one occurrence')
        self.assertEqual(0, self.check())
        self.write(gate.ALLOWLIST_FILE,
                   'docs/NOTES.md %s\n' % SPACED_SOURCE.split(' ')[0])
        self.commit('allow only the first word')
        self.assertEqual(1, self.check())

    def test_the_same_token_in_another_file_is_not_allowed(self):
        self.leak('docs/OTHER.md')
        self.write(gate.ALLOWLIST_FILE, 'docs/NOTES.md %s\n' % HOME_PATH)
        self.commit('allow the occurrence of another file')
        self.assertEqual(1, self.check())

    def test_another_token_in_the_allowed_file_is_not_allowed(self):
        self.write('docs/NOTES.md', '%s/out.html\nabout the %s tool\n' % (HOME_PATH, TERM))
        self.write(gate.ALLOWLIST_FILE, 'docs/NOTES.md %s\n' % HOME_PATH)
        self.commit('allow only the path token')
        self.assertEqual(1, self.check())
        self.assertIn('docs/NOTES.md:2: %s' % gate.TERM_RULE, self.output)
        self.assertNotIn(gate.PATH_RULE, self.output)

    def test_there_is_no_pattern_and_no_rule_wide_skip(self):
        self.leak()
        for token in ('*', gate.PATH_RULE, POSIX_HOME, HOME_PATH[:-1], HOME_PATH + '/out.html'):
            with self.subTest(token=token):
                self.write(gate.ALLOWLIST_FILE, 'docs/NOTES.md %s\n' % token)
                self.commit('try a wider allow-list entry')
                self.assertEqual(1, self.check())

    def test_an_entry_that_matched_nothing_is_reported_with_its_path_and_token(self):
        self.write(gate.ALLOWLIST_FILE, 'docs/NOTES.md %s\n' % HOME_PATH)
        self.commit('allow an occurrence that is not there')
        self.assertEqual(0, self.check())
        self.assertIn('allows "docs/NOTES.md %s", which nothing in this change matched'
                      % HOME_PATH, self.output)

    def test_a_term_added_to_the_term_file_is_not_a_hit_against_itself(self):
        self.write(gate.TERMS_FILE, '%s\n%s\n' % (TERMS_FILE_TEXT.strip(), 'another'))
        self.commit('extend the term file')
        self.assertEqual(0, self.check())

    def test_the_allow_list_own_content_is_not_scanned(self):
        self.write(gate.ALLOWLIST_FILE, 'docs/NOTES.md %s\n' % HOME_PATH)
        self.commit('add an allow-list entry')
        self.assertEqual(0, self.check())
        self.assertIn('scanned 0 file(s)', self.output)

    def test_the_rule_files_are_the_two_documented_paths(self):
        self.assertEqual((gate.TERMS_FILE, gate.ALLOWLIST_FILE), gate.RULE_FILES)

    def test_an_absent_allow_list_allows_nothing(self):
        self.leak()
        self.assertFalse((self.root / gate.ALLOWLIST_FILE).exists())
        self.assertEqual(1, self.check())


class ProvenToSeeContent(Repository):
    """PTG-109: a gate that scans nothing passes everything, so plant what it must refuse."""

    def setUp(self):
        super().setUp()
        self.shipped = (REPO_ROOT / gate.TERMS_FILE).read_text(encoding='utf-8')
        self.write(gate.TERMS_FILE, self.shipped)
        self.commit('use the shipped term list')
        self.base = self.head()

    def test_the_shipped_term_list_is_not_empty(self):
        self.assertTrue(gate.load_terms(REPO_ROOT))

    def test_every_shipped_term_planted_in_an_added_line_fails(self):
        for term in gate.load_terms(REPO_ROOT):
            with self.subTest(term=term):
                self.write('docs/PLANTED.md', 'a line that mentions %s here\n' % term)
                self.commit('plant a term')
                self.assertEqual(1, self.check())
                self.assertIn('docs/PLANTED.md:1: %s' % gate.TERM_RULE, self.output)
                self.assertIn('(matched: %s)' % term, self.output)

    def test_every_shipped_term_planted_as_two_words_fails(self):
        for term in gate.load_terms(REPO_ROOT):
            middle = len(term) // 2
            apart = '%s %s' % (term[:middle], term[middle:])
            with self.subTest(term=apart):
                self.write('docs/PLANTED.md', 'a line that mentions the %s here\n' % apart)
                self.commit('plant a term written as two words')
                self.assertEqual(1, self.check())
                self.assertIn('docs/PLANTED.md:1: %s' % gate.TERM_RULE, self.output)
                self.assertIn('(matched: %s)' % term, self.output)

    def test_every_shipped_term_planted_in_the_title_or_body_fails(self):
        for term in gate.load_terms(REPO_ROOT):
            for option, label in (('--pr-title-file', gate.TITLE_LABEL),
                                  ('--pr-body-file', gate.BODY_LABEL)):
                with self.subTest(term=term, label=label):
                    path = self.write('text.txt', 'about %s\n' % term)
                    self.assertEqual(1, self.check(option, str(path)))
                    self.assertIn('%s:1: %s' % (label, gate.TERM_RULE), self.output)

    def test_every_user_path_shape_planted_in_an_added_line_fails(self):
        for planted in (HOME_PATH, USERS_PATH, WINDOWS_PATH, 'file://' + HOME_PATH):
            with self.subTest(planted=planted):
                self.write('docs/PLANTED.md', 'the output went to %s/out\n' % planted)
                self.commit('plant a user path')
                self.assertEqual(1, self.check())
                self.assertIn('docs/PLANTED.md:1: %s' % gate.PATH_RULE, self.output)

    def test_a_planted_data_file_fails(self):
        self.write('%s/planted/report.md' % gate.DATA_DIRECTORY, 'A clean report.\n')
        self.commit('plant task data')
        self.assertEqual(1, self.check())
        self.assertIn('%s/planted/report.md:0' % gate.DATA_DIRECTORY, self.output)

    def test_repository_configuration_cannot_blind_the_gate(self):
        for name, value in (('diff.external', '/bin/true'), ('diff.context', '7'),
                            ('diff.noprefix', 'true'), ('diff.renames', 'copies'),
                            ('color.diff', 'always'), ('color.ui', 'always'),
                            ('diff.suppressBlankEmpty', 'true')):
            with self.subTest(configuration=name):
                self.git('config', name, value)
                self.write('docs/PLANTED.md', 'the output went to %s/out\n' % HOME_PATH)
                self.commit('plant a user path under %s' % name)
                self.assertEqual(1, self.check())
                self.assertIn('docs/PLANTED.md:1: %s' % gate.PATH_RULE, self.output)
                self.git('config', '--unset', name)
                (self.root / 'docs' / 'PLANTED.md').unlink()
                self.commit('remove the planted file')

    def test_a_textconv_filter_cannot_blind_the_gate(self):
        self.write('.gitattributes', '*.md diff=hidden\n')
        self.git('config', 'diff.hidden.textconv', '/bin/true')
        self.write('docs/PLANTED.md', 'the output went to %s/out\n' % HOME_PATH)
        self.commit('plant a user path behind a textconv filter')
        self.assertEqual(1, self.check())
        self.assertIn('docs/PLANTED.md:1: %s' % gate.PATH_RULE, self.output)

    def test_the_shipped_rule_files_parse(self):
        self.assertIsInstance(gate.load_allowlist(REPO_ROOT), tuple)


if __name__ == '__main__':
    unittest.main()
