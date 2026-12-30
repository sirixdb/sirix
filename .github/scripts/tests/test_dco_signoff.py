"""Behavioral contracts of the DCO sign-off check, one class per requirement ID.

The requirements are DCO-1 to DCO-8 in the module docstring of `.github/scripts/dco_signoff.py`.
Commits are made in a throwaway repository with git's own configuration switched off, so the
user's settings cannot decide what a fixture commit looks like.
"""
import contextlib
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch
import urllib.error

SCRIPT = Path(__file__).resolve().parents[1] / 'dco_signoff.py'
SPEC = importlib.util.spec_from_file_location('dco_signoff', SCRIPT)
dco = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(dco)

REPO_ROOT = Path(__file__).resolve().parents[3]

AUTHOR = 'Ada Author'
EMAIL = 'ada@example.invalid'
OTHER_EMAIL = 'bob@example.invalid'
# The SHA-256 of the <pre> text of https://developercertificate.org/ as published on 2026-12-05.
DCO_SHA256 = 'f7ac75b443f4ca16b503241344b41aeff9503b0c30bedc2b119551d83cb0fa90'


def sign_off(email=EMAIL, name=AUTHOR, key='Signed-off-by'):
    return '%s: %s <%s>' % (key, name, email)


def message(subject, *trailers, body=None):
    parts = [subject]
    if body is not None:
        parts.append(body)
    if trailers:
        parts.append('\n'.join(trailers))
    return '\n\n'.join(parts) + '\n'


def run_cli(root, *arguments):
    """Exercise main with the script installed in a fixture repository, independent of cwd."""
    script = root / '.github' / 'scripts' / SCRIPT.name
    out = io.StringIO()
    with patch.object(dco, '__file__', str(script)), contextlib.redirect_stdout(out), \
            contextlib.redirect_stderr(io.StringIO()):
        try:
            status = dco.main(list(arguments))
        except SystemExit as error:
            status = error.code
    return status, out.getvalue()


def never_called(commit):
    raise AssertionError('no account lookup expected for %s' % commit.short)


def no_account(commit):
    return None


class Repository(unittest.TestCase):
    """A repository with one base commit on `main`; the pull request's commits follow it."""

    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root)
        self.env = dict(os.environ, GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM='1',
                        GIT_COMMITTER_NAME='Committer', GIT_COMMITTER_EMAIL='c@example.invalid')
        self.git('init', '-q', '-b', 'main')
        self.base = self.commit('base', email='base@example.invalid')

    def git(self, *arguments):
        completed = subprocess.run(['git', '-C', str(self.root)] + list(arguments),
                                   env=self.env, capture_output=True, check=True)
        return completed.stdout.decode('utf-8').strip()

    def commit(self, text, email=EMAIL, name=AUTHOR, *options):
        self.git('-c', 'user.name=%s' % name, '-c', 'user.email=%s' % email,
                 'commit', '-q', '--allow-empty', '--cleanup=verbatim', '-m', text, *options)
        return self.git('rev-parse', 'HEAD')

    def head(self):
        return self.git('rev-parse', 'HEAD')

    def run_check(self, resolve=no_account, base=None):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            status = dco.check(self.root, base or self.base, self.head(), resolve)
        return status, out.getvalue()

    def verdict(self, resolve=no_account):
        commits = dco.list_commits(self.root, self.base, self.head())
        return dco.judge(commits, resolve)


class DcoFile(unittest.TestCase):
    """DCO-1: the Developer Certificate of Origin 1.1, verbatim, at the repository root."""

    def test_the_file_is_the_published_text_byte_for_byte(self):
        content = (REPO_ROOT / 'DCO').read_bytes()
        self.assertEqual(DCO_SHA256, hashlib.sha256(content).hexdigest())

    def test_the_file_keeps_its_title_version_and_copyright_line(self):
        lines = (REPO_ROOT / 'DCO').read_text(encoding='ascii').splitlines()
        self.assertEqual(['Developer Certificate of Origin', 'Version 1.1'], lines[:2])
        self.assertIn('Copyright (C) 2004, 2006 The Linux Foundation and its contributors.',
                      lines)


class MatchingSignOff(Repository):
    """DCO-2: a sign-off by the author on every commit that is not a merge."""

    def test_a_sign_off_with_the_author_email_passes(self):
        self.commit(message('Add a feature', sign_off()))
        self.assertEqual((1, 1, 0), self.counts())

    def test_git_commit_dash_s_writes_a_sign_off_that_passes(self):
        # `-s` signs off with the committer identity, which is the author's in a normal commit.
        self.env.update(GIT_COMMITTER_NAME=AUTHOR, GIT_COMMITTER_EMAIL=EMAIL)
        self.commit('Add a feature', EMAIL, AUTHOR, '-s')
        self.assertEqual((1, 1, 0), self.counts())

    def test_a_sign_off_by_someone_who_only_committed_does_not_count_for_the_author(self):
        self.env.update(GIT_COMMITTER_NAME='Bob', GIT_COMMITTER_EMAIL=OTHER_EMAIL)
        self.commit('Applied for Ada', EMAIL, AUTHOR, '-s')
        self.assertEqual((1, 0, 1), self.counts())

    def test_a_commit_without_a_sign_off_fails_and_says_so(self):
        self.commit(message('Add a feature'))
        failures = self.verdict().failures
        self.assertEqual([dco.NO_SIGN_OFF % EMAIL], [failure.reason for failure in failures])

    def test_a_sign_off_with_another_email_fails_naming_both(self):
        self.commit(message('Add a feature', sign_off(OTHER_EMAIL)))
        failures = self.verdict().failures
        self.assertEqual([dco.MISMATCH % (EMAIL, OTHER_EMAIL)],
                         [failure.reason for failure in failures])

    def test_emails_compare_without_regard_to_case(self):
        self.commit(message('Upper trailer', sign_off(EMAIL.upper())))
        self.commit(message('Upper author', sign_off()), EMAIL.upper())
        self.assertEqual((2, 2, 0), self.counts())

    def test_the_trailer_key_matches_in_any_case(self):
        self.commit(message('Lower key', sign_off(key='signed-off-by')))
        self.commit(message('Upper key', sign_off(key='SIGNED-OFF-BY')))
        self.assertEqual((2, 2, 0), self.counts())

    def test_a_sign_off_outside_the_final_paragraph_is_no_trailer(self):
        self.commit(message('Signed in the middle', body=sign_off() + '\n\nMore text after it.'))
        self.assertEqual((1, 0, 1), self.counts())

    def test_a_sign_off_in_the_subject_line_is_no_trailer(self):
        self.commit(sign_off() + '\n')
        self.assertEqual((1, 0, 1), self.counts())

    def test_one_matching_sign_off_among_several_is_enough(self):
        self.commit(message('Pair work', sign_off(OTHER_EMAIL, 'Bob'), sign_off()))
        self.assertEqual((1, 1, 0), self.counts())

    def test_several_sign_offs_none_of_them_the_author_fail_naming_each(self):
        third = 'carol@example.invalid'
        self.commit(message('Pair work', sign_off(OTHER_EMAIL, 'Bob'), sign_off(third, 'Carol')))
        failures = self.verdict().failures
        self.assertEqual([dco.MISMATCH % (EMAIL, '%s, %s' % (OTHER_EMAIL, third))],
                         [failure.reason for failure in failures])

    def test_a_sign_off_among_other_trailers_counts(self):
        self.commit(message('Co-authored', sign_off(),
                            'Co-authored-by: Bob <%s>' % OTHER_EMAIL))
        self.assertEqual((1, 1, 0), self.counts())

    def test_a_value_that_is_not_name_and_email_is_no_sign_off(self):
        for value in (EMAIL, '<%s>' % EMAIL, '%s %s' % (AUTHOR, EMAIL),
                      '%s <%s> trailing' % (AUTHOR, EMAIL), '%s <>' % AUTHOR,
                      '%s <%s> <%s>' % (AUTHOR, EMAIL, EMAIL)):
            with self.subTest(value=value):
                commit = dco.Commit('a' * 40, 'aaaaaaa', 1, EMAIL, 's', (value,))
                self.assertEqual([], dco.sign_off_emails(commit))

    def test_a_well_formed_value_yields_its_email(self):
        for value in ('%s <%s>' % (AUTHOR, EMAIL), '  %s   <%s>  ' % (AUTHOR, EMAIL),
                      'Zoë Ŝmith <%s>' % EMAIL, 'A<%s>' % EMAIL):
            with self.subTest(value=value):
                commit = dco.Commit('a' * 40, 'aaaaaaa', 1, EMAIL, 's', (value,))
                self.assertEqual([EMAIL], dco.sign_off_emails(commit))

    def test_a_malformed_sign_off_alone_fails_as_no_sign_off(self):
        self.commit(message('Bare email', 'Signed-off-by: %s' % EMAIL))
        failures = self.verdict().failures
        self.assertEqual([dco.NO_SIGN_OFF % EMAIL], [failure.reason for failure in failures])

    def test_a_merge_commit_is_skipped_and_counted(self):
        self.commit(message('Main side', sign_off()))
        self.git('checkout', '-q', '-b', 'side', self.base)
        self.commit(message('Side', sign_off()))
        self.git('checkout', '-q', 'main')
        self.git('-c', 'user.name=M', '-c', 'user.email=%s' % OTHER_EMAIL,
                 'merge', '-q', '--no-ff', '-m', 'Merge without a sign-off', 'side')
        verdict = self.verdict()
        self.assertEqual((3, 2, 1, ()), (verdict.checked, verdict.signed, verdict.merges,
                                         verdict.failures))

    def test_a_trailer_needs_the_name_before_the_email(self):
        self.commit(message('Name missing', 'Signed-off-by: <%s>' % EMAIL))
        self.assertEqual((1, 0, 1), self.counts())

    def test_a_configured_trailer_separator_does_not_widen_what_a_sign_off_is(self):
        self.git('config', 'trailer.separators', ':=')
        self.commit(message('Equals sign', 'Signed-off-by= %s <%s>' % (AUTHOR, EMAIL)))
        self.assertEqual((1, 0, 1), self.counts())

    @unittest.skipUnless(shutil.which('ssh-keygen'), 'needs ssh-keygen to sign a commit')
    def test_a_signed_commit_reads_like_any_other_when_signatures_are_shown(self):
        key = self.root / 'signing-key'
        subprocess.run(['ssh-keygen', '-q', '-t', 'ed25519', '-N', '', '-f', str(key)],
                       check=True, capture_output=True)
        self.git('config', 'gpg.format', 'ssh')
        self.commit(message('Signed and signed off', sign_off()), EMAIL, AUTHOR,
                    '--gpg-sign=%s' % key)
        self.git('config', 'log.showSignature', 'true')
        commits = dco.list_commits(self.root, self.base, self.head())
        self.assertEqual([self.head()], [commit.sha for commit in commits])
        self.assertEqual((1, 1, 0), self.counts())

    def counts(self):
        verdict = self.verdict()
        return verdict.checked, verdict.signed, len(verdict.failures)


class ExemptAuthors(Repository):
    """DCO-3: the maintainer and the bots need no sign-off; attribution decides."""

    def test_the_exempt_accounts_are_the_maintainer_and_the_bots(self):
        self.assertEqual({'johanneslichtenberger', 'dependabot[bot]', 'renovate[bot]',
                          'github-actions[bot]'}, dco.folded(dco.EXEMPT_LOGINS))

    def test_each_exempt_email_passes_without_a_sign_off_in_any_case(self):
        for email in dco.EXEMPT_EMAILS:
            self.commit(message('Exempt'), email)
            self.commit(message('Exempt upper'), email.upper())
        verdict = self.verdict()
        self.assertEqual((2 * len(dco.EXEMPT_EMAILS), 0, ()),
                         (verdict.exempt, verdict.signed, verdict.failures))

    def test_each_exempt_email_belongs_to_an_exempt_account(self):
        logins = dco.folded(dco.EXEMPT_LOGINS)
        for email in dco.EXEMPT_EMAILS:
            with self.subTest(email=email):
                local = email.split('@')[0].split('+')[-1].casefold()
                self.assertTrue(local in logins or email.endswith('@sirix.io'))

    def test_an_exempt_account_passes_without_a_sign_off_in_any_case(self):
        self.commit(message('By the maintainer'), 'one@example.invalid')
        self.commit(message('By a bot'), 'two@example.invalid')
        accounts = {'one@example.invalid': 'johanneslichtenberger',
                    'two@example.invalid': 'Dependabot[bot]'}
        verdict = self.verdict(lambda commit: accounts[commit.author_email])
        self.assertEqual((2, ()), (verdict.exempt, verdict.failures))

    def test_another_account_or_none_fails(self):
        self.commit(message('Someone'), 'one@example.invalid')
        self.commit(message('Nobody'), 'two@example.invalid')
        accounts = {'one@example.invalid': 'someone', 'two@example.invalid': None}
        verdict = self.verdict(lambda commit: accounts[commit.author_email])
        self.assertEqual(2, len(verdict.failures))

    def test_a_signed_or_exempt_email_commit_is_never_looked_up(self):
        self.commit(message('Signed', sign_off()))
        self.commit(message('Exempt'), dco.EXEMPT_EMAILS[0])
        verdict = self.verdict(never_called)
        self.assertEqual((1, 1), (verdict.signed, verdict.exempt))

    def test_an_author_email_is_looked_up_once(self):
        for index in range(3):
            self.commit(message('Unsigned %d' % index))
        self.commit(message('Unsigned upper'), EMAIL.upper())
        asked = []

        def resolve(commit):
            asked.append(commit.author_email)
            return 'someone'

        verdict = self.verdict(resolve)
        self.assertEqual(([EMAIL], 4), (asked, len(verdict.failures)))

    def test_without_a_repository_no_account_is_exempt(self):
        self.commit(message('Unsigned'))
        status, output = run_cli(self.root, 'check', '--base-sha', self.base,
                                 '--head-sha', self.head())
        self.assertEqual(1, status)
        self.assertIn('0 exempt', output)
        self.assertIsNone(dco.no_lookup(None))

    def test_a_mailmap_cannot_turn_an_author_into_an_exempt_one(self):
        (self.root / '.mailmap').write_text('Maintainer <%s> <%s>\n'
                                            % (dco.EXEMPT_EMAILS[0], EMAIL))
        self.git('add', '.mailmap')
        self.commit(message('Mapped'))
        self.assertEqual(
            'Maintainer <%s>' % dco.EXEMPT_EMAILS[0],
            self.git('-c', 'log.mailmap=true', 'log', '-1', '--format=%aN <%aE>'))
        self.assertEqual(1, len(self.verdict(no_account).failures))

    def test_a_mailmap_turned_on_in_configuration_is_still_not_applied(self):
        (self.root / '.mailmap').write_text('Maintainer <%s> <%s>\n'
                                            % (dco.EXEMPT_EMAILS[0], EMAIL))
        self.git('config', 'log.mailmap', 'true')
        self.commit(message('Mapped'))
        self.assertEqual(1, len(self.verdict(no_account).failures))

    def test_the_command_line_looks_accounts_up_with_the_environment_token(self):
        self.commit(message('Unsigned'))
        head = self.head()
        seen = []

        def urlopen(request, timeout):
            seen.append(request.get_header('Authorization'))
            return FakeResponse(json.dumps(
                {'sha': head, 'author': {'login': 'JohannesLichtenberger'}}).encode())

        with patch.dict(os.environ, {'GITHUB_TOKEN': 'from-env'}), \
                patch.object(dco.urllib.request, 'urlopen', urlopen):
            status, output = run_cli(self.root, 'check', '--base-sha', self.base,
                                     '--head-sha', head, '--repository', 'owner/name')
        self.assertEqual((0, ['Bearer from-env']), (status, seen))
        self.assertIn('1 exempt', output)

    def test_without_a_token_in_the_environment_the_lookup_is_unauthenticated(self):
        self.commit(message('Unsigned'))
        head = self.head()
        seen = []

        def urlopen(request, timeout):
            seen.append(request.get_header('Authorization'))
            return FakeResponse(json.dumps({'sha': head, 'author': None}).encode())

        environment = {key: value for key, value in os.environ.items() if key != 'GITHUB_TOKEN'}
        with patch.dict(os.environ, environment, clear=True), \
                patch.object(dco.urllib.request, 'urlopen', urlopen):
            status, _ = run_cli(self.root, 'check', '--base-sha', self.base,
                                '--head-sha', head, '--repository', 'owner/name')
        self.assertEqual((1, [None]), (status, seen))


class FakeResponse(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class AccountLookup(unittest.TestCase):
    """DCO-3 and DCO-7: the GitHub API names the account a commit is attributed to."""

    COMMIT = dco.Commit('b' * 40, 'bbbbbbb', 1, EMAIL, 'subject', ())

    def resolver(self, payload=None, error=None, token='secret'):
        requests = []

        def opener(request, timeout):
            requests.append((request, timeout))
            if error is not None:
                raise error
            body = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
            return FakeResponse(body)

        return dco.github_login_resolver('owner/name', token, opener), requests

    def test_the_login_of_the_attributed_account_is_returned(self):
        resolve, requests = self.resolver({'sha': 'b' * 40, 'author': {'login': 'someone'}})
        self.assertEqual('someone', resolve(self.COMMIT))
        request, timeout = requests[0]
        self.assertEqual('https://api.github.com/repos/owner/name/commits/' + 'b' * 40,
                         request.full_url)
        self.assertEqual('Bearer secret', request.get_header('Authorization'))
        self.assertEqual('application/vnd.github+json', request.get_header('Accept'))
        self.assertEqual(dco.LOOKUP_TIMEOUT_SECONDS, timeout)

    def test_without_a_token_no_authorization_is_sent(self):
        resolve, requests = self.resolver({'sha': 'b' * 40, 'author': None}, token='')
        resolve(self.COMMIT)
        self.assertIsNone(requests[0][0].get_header('Authorization'))

    def test_a_commit_attributed_to_no_account_has_no_login(self):
        for author in (None, 'not an object'):
            with self.subTest(author=author):
                resolve, _ = self.resolver({'sha': 'b' * 40, 'author': author})
                self.assertIsNone(resolve(self.COMMIT))

    def test_an_http_error_fails_closed_naming_the_commit_and_status(self):
        error = urllib.error.HTTPError('u', 404, 'Not Found', {}, None)
        self.addCleanup(error.close)
        resolve, _ = self.resolver(error=error)
        with self.assertRaisesRegex(dco.GateError, 'commit bbbbbbb failed: HTTP 404'):
            resolve(self.COMMIT)

    def test_a_network_error_or_bad_json_fails_closed(self):
        for error, payload in ((urllib.error.URLError('down'), None),
                               (OSError('reset'), None), (None, b'not json'),
                               (None, b'\xff')):
            with self.subTest(error=error, payload=payload):
                resolve, _ = self.resolver(payload, error)
                with self.assertRaisesRegex(dco.GateError, 'commit bbbbbbb failed'):
                    resolve(self.COMMIT)

    def test_an_answer_that_is_not_the_commit_fails_closed(self):
        for payload in ({'sha': 'c' * 40, 'author': None}, {'author': None}, ['list']):
            with self.subTest(payload=payload):
                resolve, _ = self.resolver(payload)
                with self.assertRaisesRegex(dco.GateError, 'did not return that commit'):
                    resolve(self.COMMIT)

    def test_a_repository_name_with_dots_is_accepted(self):
        for repository in ('sirixdb/sirix', 'owner/name.js', 'my-org/.github', 'o/a_b-c'):
            with self.subTest(repository=repository):
                self.assertTrue(callable(dco.github_login_resolver(repository, '')))

    def test_a_repository_that_is_not_owner_and_name_is_refused(self):
        for repository in ('owner', 'owner/name/extra', '../name', 'owner/..', 'owner/.',
                           'own.er/name', 'owner/na me', ''):
            with self.subTest(repository=repository):
                with self.assertRaisesRegex(dco.GateError, 'owner/name'):
                    dco.github_login_resolver(repository, '')


class EveryCommit(Repository):
    """DCO-4: every commit of the range is checked, and each failing one is named."""

    def test_more_commits_than_any_page_are_all_checked(self):
        stream = []
        for index in range(1, 151):
            signed = '' if index == 120 else '\n\n' + sign_off()
            text = 'Commit %d%s\n' % (index, signed)
            stream.append('commit refs/heads/main\nauthor %s <%s> 0 +0000\n'
                          'committer C <c@example.invalid> 0 +0000\ndata %d\n%s'
                          % (AUTHOR, EMAIL, len(text.encode()), text))
            if index == 1:
                stream[-1] += 'from %s\n' % self.base
        subprocess.run(['git', '-C', str(self.root), 'fast-import', '--quiet'],
                       input=''.join(stream).encode(), env=self.env, check=True)
        verdict = self.verdict(no_account)
        self.assertEqual((150, 149), (verdict.checked, verdict.signed))
        self.assertEqual(['Commit 120'], [failure.commit.subject for failure in verdict.failures])

    def test_commits_after_a_merge_are_still_checked(self):
        self.git('checkout', '-q', '-b', 'side', self.base)
        self.commit(message('Side', sign_off()))
        self.git('checkout', '-q', 'main')
        self.git('-c', 'user.name=M', '-c', 'user.email=%s' % EMAIL,
                 'merge', '-q', '--no-ff', '-m', 'Merge', 'side')
        self.commit(message('Unsigned after the merge'))
        verdict = self.verdict()
        self.assertEqual((3, 1), (verdict.checked, verdict.merges))
        self.assertEqual(['Unsigned after the merge'],
                         [failure.commit.subject for failure in verdict.failures])

    def test_commits_already_on_the_base_are_not_checked(self):
        self.commit(message('Unsigned but on the base'))
        self.base = self.head()
        self.commit(message('Signed', sign_off()))
        self.assertEqual((1, ()), (self.verdict().checked, self.verdict().failures))

    def test_each_failing_commit_is_an_annotation_with_short_sha_subject_and_reason(self):
        first = self.commit(message('First unsigned'))
        self.commit(message('Signed', sign_off()))
        second = self.commit(message('Second unsigned', sign_off(OTHER_EMAIL)))
        status, output = self.run_check(no_account)
        lines = output.splitlines()
        expected = [
            '::error title=DCO sign-off missing::%s "First unsigned": %s'
            % (self.short(first), dco.NO_SIGN_OFF % EMAIL),
            '::error title=DCO sign-off missing::%s "Second unsigned": %s'
            % (self.short(second), dco.MISMATCH % (EMAIL, OTHER_EMAIL)),
        ]
        self.assertEqual(1, status)
        self.assertEqual(expected, [line for line in lines if line.startswith('::error')])

    def test_a_clean_range_passes(self):
        self.commit(message('Signed', sign_off()))
        status, output = self.run_check()
        self.assertEqual(0, status)
        self.assertNotIn('::error', output)

    def test_annotation_text_is_escaped_so_a_subject_cannot_end_the_command(self):
        self.assertEqual('100%25 done%0D%0A::warning::x',
                         dco.escape_annotation('100% done\r\n::warning::x'))

    def test_a_subject_with_a_percent_sign_is_escaped_in_the_annotation(self):
        self.commit(message('Raise coverage to 85%'))
        _, output = self.run_check(no_account)
        self.assertIn('"Raise coverage to 85%25":', output)

    def short(self, sha):
        return self.git('rev-parse', '--short', sha)


class Remedy(Repository):
    """DCO-5: a failing run says how to sign off new and existing commits."""

    def test_the_remedy_names_every_command_and_the_merge_base(self):
        fork_point = self.commit(message('Shared', sign_off()))
        self.git('checkout', '-q', '-b', 'feature')
        self.commit(message('Unsigned'))
        head = self.head()
        self.git('checkout', '-q', 'main')
        advanced_base = self.commit(message('Main moved on', sign_off()))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            status = dco.check(self.root, advanced_base, head, no_account)
        output = out.getvalue()
        self.assertEqual(1, status)
        for command in ('git commit -s', 'git commit --amend -s --no-edit',
                        'git rebase --signoff %s' % fork_point, 'git push --force-with-lease'):
            with self.subTest(command=command):
                self.assertIn(command, output)
        self.assertIn('git config user.email', output)
        self.assertIn('Co-authors sign off too', output)

    def test_a_passing_run_prints_no_remedy(self):
        self.commit(message('Signed', sign_off()))
        status, output = self.run_check()
        self.assertEqual(0, status)
        self.assertNotIn('git rebase', output)


class FailClosed(Repository):
    """DCO-7: input the check cannot judge fails with status 2, never a pass."""

    def test_a_base_or_head_that_is_not_a_full_commit_id_is_refused(self):
        head = self.commit(message('Signed', sign_off()))
        for base, tip, option in ((self.base[:12], head, '--base-sha'),
                                  (self.base.upper(), head, '--base-sha'),
                                  (self.base, head[:12], '--head-sha'),
                                  (self.base, 'HEAD', '--head-sha')):
            with self.subTest(base=base, tip=tip):
                status, output = run_cli(self.root, 'check', '--base-sha', base,
                                         '--head-sha', tip)
                self.assertEqual(2, status)
                self.assertIn('::error::%s must be a full 40-character' % option, output)

    def test_an_unknown_commit_fails_closed(self):
        status, output = run_cli(self.root, 'check', '--base-sha', self.base,
                                 '--head-sha', 'f' * 40)
        self.assertEqual(2, status)
        self.assertIn('::error::git log failed with status', output)

    def test_unrelated_histories_without_a_merge_base_fail_closed(self):
        self.git('checkout', '-q', '--orphan', 'other')
        other = self.commit(message('Unrelated', sign_off()))
        status, output = run_cli(self.root, 'check', '--base-sha', self.base,
                                 '--head-sha', other)
        self.assertEqual(2, status)
        self.assertIn('::error::git merge-base failed', output)

    def test_git_output_that_is_not_utf8_fails_closed(self):
        completed = subprocess.CompletedProcess([], 0, stdout=b'\xff\xfe', stderr=b'')
        with patch.object(dco.subprocess, 'run', return_value=completed):
            with self.assertRaisesRegex(dco.GateError, 'output of git log is not valid UTF-8'):
                dco.list_commits(self.root, self.base, self.base)

    def test_git_error_text_that_is_not_utf8_still_fails_closed_naming_the_status(self):
        completed = subprocess.CompletedProcess([], 128, stdout=b'', stderr=b'fatal: \xff bad')
        with patch.object(dco.subprocess, 'run', return_value=completed):
            with self.assertRaisesRegex(dco.GateError,
                                        'git log failed with status 128: fatal: \ufffd bad'):
                dco.list_commits(self.root, self.base, self.base)

    def test_a_record_with_the_wrong_number_of_fields_fails_closed(self):
        for record in ('a' + dco.FIELD + 'b' + dco.RECORD,
                       dco.FIELD.join('abcdefg') + dco.RECORD):
            with self.subTest(record=record):
                with self.assertRaisesRegex(dco.GateError, 'git log record has'):
                    dco.parse_commits(record)

    def test_a_lookup_failure_fails_the_run_closed(self):
        self.commit(message('Unsigned'))

        def resolve(commit):
            raise dco.GateError('lookup broke')

        status, output = run_cli_with_resolver(self.root, self.base, self.head(), resolve)
        self.assertEqual((2, '::error::lookup broke'), (status, output.strip()))

    def test_a_bad_repository_option_fails_closed(self):
        status, output = run_cli(self.root, 'check', '--base-sha', self.base,
                                 '--head-sha', self.head(), '--repository', 'nope')
        self.assertEqual(2, status)
        self.assertIn('::error::--repository must be owner/name', output)

    def test_missing_arguments_are_refused_by_the_command_line(self):
        for arguments in ((), ('check',), ('check', '--base-sha', 'a' * 40),
                          ('check', '--head-sha', 'a' * 40)):
            with self.subTest(arguments=arguments):
                self.assertEqual(2, run_cli(self.root, *arguments)[0])

    def test_an_error_message_is_escaped_in_its_annotation(self):
        def resolve(commit):
            raise dco.GateError('50% broken\nsecond line')

        self.commit(message('Unsigned'))
        status, output = run_cli_with_resolver(self.root, self.base, self.head(), resolve)
        self.assertEqual((2, '::error::50%25 broken%0Asecond line'), (status, output.strip()))


def run_cli_with_resolver(root, base, head, resolve):
    """Run main with `--repository` whose resolver is `resolve`."""
    with patch.object(dco, 'github_login_resolver', lambda repository, token: resolve):
        return run_cli(root, 'check', '--base-sha', base, '--head-sha', head,
                       '--repository', 'owner/name')


class Surface(Repository):
    """DCO-8: every run says how many commits it checked and how each was judged."""

    def test_the_counts_name_every_kind_of_commit(self):
        self.commit(message('Signed', sign_off()))
        self.commit(message('Exempt'), dco.EXEMPT_EMAILS[0])
        self.commit(message('Unsigned'))
        for side in ('side', 'other'):
            self.git('checkout', '-q', '-b', side, self.base)
            self.commit(message(side, sign_off()))
            self.git('checkout', '-q', 'main')
            self.git('-c', 'user.name=M', '-c', 'user.email=%s' % EMAIL,
                     'merge', '-q', '--no-ff', '-m', 'Merge ' + side, side)
        status, output = self.run_check(no_account)
        self.assertEqual(1, status)
        self.assertEqual('checked 7 commit(s): 3 signed off, 1 exempt, 2 merge(s) skipped, '
                         '1 failing', output.splitlines()[0])

    def test_an_empty_range_says_it_checked_nothing(self):
        status, output = self.run_check()
        self.assertEqual(0, status)
        self.assertEqual(['checked 0 commit(s): 0 signed off, 0 exempt, 0 merge(s) skipped, '
                          '0 failing', 'every commit is signed off'], output.splitlines())


if __name__ == '__main__':
    unittest.main()
