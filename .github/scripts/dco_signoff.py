#!/usr/bin/env python3
"""Require a Developer Certificate of Origin sign-off on the commits of a pull request.

The repository's `DCO` file is the Developer Certificate of Origin 1.1. A contributor certifies it
for a commit by adding a `Signed-off-by: Name <email>` trailer to the commit message, which
`git commit -s` does. This check reads every commit a pull request adds and fails, naming each
commit, when one lacks that sign-off. See docs/VERIFICATION.md#dco-sign-off-check.

Requirements, with stable IDs. The tests in `tests/test_dco_signoff.py` are derived from them, one
test class per ID. DCO-1 (the `DCO` file) and DCO-6 (the contributor documentation) are met outside
this script; the suite checks DCO-1 as well.

DCO-2 - a matching sign-off on every commit that is not a merge
    A commit passes when its message carries a `Signed-off-by` trailer whose value is
    `Name <email>`, with a non-empty name, and whose email equals the commit's author email,
    compared case-insensitively. Trailers are read with git's own trailer parser, the one
    `git commit -s` writes for: a sign-off counts only in the trailer block at the end of the
    message, and the key matches in any case. Configuration cannot change what is read: the
    trailer separator is pinned to `:`, and a signed commit reads like any other even when
    `log.showSignature` is set. With several sign-offs, one whose email matches the
    author is enough. A value that is not `Name <email>` is no sign-off. A merge commit - one with
    more than one parent - needs no sign-off: it is skipped and counted.

DCO-3 - exempt authors
    A commit passes without a sign-off when its author email is one of `EXEMPT_EMAILS`, or when
    GitHub attributes it to an account in `EXEMPT_LOGINS` (the maintainer and the dependency and
    automation bots), both compared case-insensitively. The account is looked up only for a commit
    that has neither a matching sign-off nor an exempt email, at most once per author email, and
    only when the repository is given; without it no commit is exempt by account. Exemption
    follows attribution, which whoever writes a commit controls: it spares the maintainer's and
    the bots' own commits, and review, not this check, decides who wrote a commit. The `.mailmap`
    file, which a pull request can change, is never applied.

DCO-4 - every commit is checked, and every failing one is named
    The checked commits are all commits reachable from the head and not from the base, however
    many there are. Each failing commit is reported as a GitHub error annotation naming its short
    SHA, its subject and why it fails: no sign-off, or sign-offs none of whose emails is the
    author's. The check then exits 1. A subject is untrusted text: the characters that would end
    or re-encode an annotation are escaped, so a subject cannot start a workflow command.

DCO-5 - the remedy
    A failing run prints how to fix it: `git commit -s` for new commits; for the commits already
    pushed, `git commit --amend -s --no-edit` when it is the last one, or `git rebase --signoff`
    onto the merge base, naming that commit, followed by `git push --force-with-lease`; and that
    the sign-off must use the author's email.

DCO-7 - fail closed
    A base or head that is not a full lowercase hexadecimal commit ID, a repository that is not
    `owner/name`, a git invocation that fails (an unknown commit, no merge base), git output that
    is not UTF-8 or cannot be parsed into commits, and an account lookup that does not answer with
    a commit each fail the check with a message naming the cause (exit status 2), never a pass.
    Missing arguments are refused by the command line itself, which also exits 2.

DCO-8 - the surface is printed
    Every run prints how many commits it checked, and of those how many were signed off, exempt,
    skipped merges and failing, so a run that checked nothing cannot look like a clean result.
"""
import argparse
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import urllib.error
import urllib.request

COMMIT_ID = re.compile(r'[0-9a-f]{40}')
# An owner has no dots; a repository name may hold them but is never only dots ('.', '..').
REPOSITORY = re.compile(r'[A-Za-z0-9-]+/(?!\.+$)[A-Za-z0-9_.-]+')
SIGN_OFF_KEY = 'Signed-off-by'
# `Name <email>`: a non-empty name, one email in angle brackets, nothing after it.
SIGN_OFF_VALUE = re.compile(r'(?P<name>[^<>]*\S)\s*<(?P<email>[^<>\s]+)>')
FIELD = '\x1d'
VALUE = '\x1f'
# `git log -z` ends every record with a NUL.
RECORD = '\x00'
# Full ID, short ID, parents, author email, subject, the sign-off values: one record per commit.
# `%ae` is the author email as recorded: unlike `%aE` it never applies a `.mailmap`.
LOG_FORMAT = ('%H%x1d%h%x1d%P%x1d%ae%x1d%s%x1d%(trailers:key=' + SIGN_OFF_KEY +
              ',valueonly,unfold,separator=%x1f)')
FIELDS = 6
API = 'https://api.github.com'
LOOKUP_TIMEOUT_SECONDS = 30
EXEMPT_LOGINS = ('JohannesLichtenberger', 'dependabot[bot]', 'renovate[bot]',
                 'github-actions[bot]')
EXEMPT_EMAILS = ('johannes.lichtenberger@sirix.io',
                 '1202851+JohannesLichtenberger@users.noreply.github.com',
                 '49699333+dependabot[bot]@users.noreply.github.com',
                 '29139614+renovate[bot]@users.noreply.github.com',
                 '41898282+github-actions[bot]@users.noreply.github.com')
NO_SIGN_OFF = 'no "Signed-off-by: Name <email>" trailer; the author email is %s'
MISMATCH = 'no Signed-off-by trailer with the author email %s; signed off as %s'
REMEDY = '''Every commit needs a "Signed-off-by: Your Name <email>" line at the end of its message,
certifying the Developer Certificate of Origin in the DCO file, with the email the commit is
authored with (git config user.email).

  New commits:             git commit -s
  Fix the last commit:     git commit --amend -s --no-edit
  Fix all commits of the pull request:
                           git rebase --signoff %s
  Then update the pull request:
                           git push --force-with-lease

Co-authors sign off too, each with their own Signed-off-by line. How and why:
CONTRIBUTING.md#sign-your-work.'''


class GateError(Exception):
    """Input the check cannot judge. It fails closed: never a pass."""


@dataclass(frozen=True)
class Commit:
    """What the check reads of one commit."""
    sha: str
    short: str
    parents: int
    author_email: str
    subject: str
    sign_offs: tuple


@dataclass(frozen=True)
class Failure:
    """A commit without a sign-off by its author, and why."""
    commit: Commit
    reason: str


@dataclass(frozen=True)
class Verdict:
    """The outcome of one run, with the counts of DCO-8."""
    checked: int
    signed: int
    exempt: int
    merges: int
    failures: tuple


def _git(root, *arguments):
    """One git invocation. A non-zero status or non-UTF-8 output fails closed."""
    # The trailer separator is pinned so user configuration cannot change which lines are trailers.
    command = ['git', '-C', str(root), '--no-pager', '-c', 'trailer.separators=:'] + list(arguments)
    completed = subprocess.run(command, capture_output=True)
    if completed.returncode != 0:
        raise GateError('git %s failed with status %d: %s'
                        % (arguments[0], completed.returncode,
                           completed.stderr.decode('utf-8', 'replace').strip()))
    try:
        return completed.stdout.decode('utf-8')
    except UnicodeDecodeError:
        raise GateError('the output of git %s is not valid UTF-8, so it cannot be checked'
                        % arguments[0])


def require_commit_id(value, option):
    if COMMIT_ID.fullmatch(value) is None:
        raise GateError('%s must be a full 40-character lowercase hexadecimal commit hash'
                        % option)
    return value


def parse_commits(output):
    """Split `git log` output in LOG_FORMAT into commits. A malformed record fails closed."""
    commits = []
    for record in output.split(RECORD):
        if not record:
            continue
        fields = record.split(FIELD)
        if len(fields) != FIELDS:
            raise GateError('a git log record has %d fields instead of %d, so it cannot be checked'
                            % (len(fields), FIELDS))
        sha, short, parents, email, subject, sign_offs = fields
        commits.append(Commit(sha, short, len(parents.split()), email, subject,
                              tuple(value for value in sign_offs.split(VALUE) if value)))
    return commits


def list_commits(root, base, head):
    """Every commit reachable from `head` and not from `base`, oldest first.

    `--no-show-signature` keeps signature verification output, which `log.showSignature` would
    print ahead of a signed commit's record, out of the records.
    """
    output = _git(root, 'log', '-z', '--reverse', '--no-show-signature',
                  '--format=' + LOG_FORMAT, '%s..%s' % (base, head))
    return parse_commits(output)


def merge_base(root, base, head):
    return _git(root, 'merge-base', base, head).strip()


def sign_off_emails(commit):
    """The emails of the commit's well-formed sign-offs, in order."""
    emails = []
    for value in commit.sign_offs:
        match = SIGN_OFF_VALUE.fullmatch(value.strip())
        if match is not None:
            emails.append(match.group('email'))
    return emails


def folded(values):
    return {value.casefold() for value in values}


def judge(commits, resolve_login):
    """Apply DCO-2 and DCO-3 to every commit. `resolve_login(commit)` names its GitHub account."""
    exempt_emails = folded(EXEMPT_EMAILS)
    exempt_logins = folded(EXEMPT_LOGINS)
    logins = {}
    signed = exempt = merges = 0
    failures = []
    for commit in commits:
        if commit.parents > 1:
            merges += 1
            continue
        author = commit.author_email.casefold()
        emails = sign_off_emails(commit)
        if author in folded(emails):
            signed += 1
            continue
        if author in exempt_emails:
            exempt += 1
            continue
        if author not in logins:
            logins[author] = resolve_login(commit)
        login = logins[author]
        if login is not None and login.casefold() in exempt_logins:
            exempt += 1
            continue
        if emails:
            reason = MISMATCH % (commit.author_email, ', '.join(emails))
        else:
            reason = NO_SIGN_OFF % commit.author_email
        failures.append(Failure(commit, reason))
    return Verdict(len(commits), signed, exempt, merges, tuple(failures))


def github_login_resolver(repository, token, opener=None):
    """A resolver that asks the GitHub API which account a commit is attributed to."""
    if REPOSITORY.fullmatch(repository) is None:
        raise GateError('--repository must be owner/name, not %r' % repository)

    def resolve(commit):
        request = urllib.request.Request('%s/repos/%s/commits/%s' % (API, repository, commit.sha))
        request.add_header('Accept', 'application/vnd.github+json')
        if token:
            request.add_header('Authorization', 'Bearer ' + token)
        try:
            with (opener or urllib.request.urlopen)(request,
                                                    timeout=LOOKUP_TIMEOUT_SECONDS) as response:
                payload = json.loads(response.read().decode('utf-8'))
        except urllib.error.HTTPError as error:
            try:
                code = error.code
            finally:
                error.close()
            raise GateError('looking up the GitHub account of commit %s failed: HTTP %d'
                            % (commit.short, code))
        except (urllib.error.URLError, OSError, ValueError) as error:
            raise GateError('looking up the GitHub account of commit %s failed: %s'
                            % (commit.short, error))
        if not isinstance(payload, dict) or payload.get('sha') != commit.sha:
            raise GateError('looking up the GitHub account of commit %s did not return that commit'
                            % commit.short)
        author = payload.get('author')
        return author.get('login') if isinstance(author, dict) else None

    return resolve


def no_lookup(_commit):
    """Without a repository there is no account to look up (DCO-3)."""
    return None


def escape_annotation(text):
    """Escape what would end or re-encode a workflow command message, as GitHub's toolkit does."""
    return text.replace('%', '%25').replace('\r', '%0D').replace('\n', '%0A')


def report(verdict, base):
    """Print the surface, every failure and the remedy; return the exit status."""
    print('checked %d commit(s): %d signed off, %d exempt, %d merge(s) skipped, %d failing'
          % (verdict.checked, verdict.signed, verdict.exempt, verdict.merges,
             len(verdict.failures)))
    if not verdict.failures:
        print('every commit is signed off')
        return 0
    for failure in verdict.failures:
        print('::error title=DCO sign-off missing::%s'
              % escape_annotation('%s "%s": %s' % (failure.commit.short, failure.commit.subject,
                                                     failure.reason)))
    print(REMEDY % base)
    return 1


def check(root, base, head, resolve_login):
    """Require a sign-off by its author on every commit of `base..head`."""
    require_commit_id(base, '--base-sha')
    require_commit_id(head, '--head-sha')
    commits = list_commits(root, base, head)
    fork_point = merge_base(root, base, head)
    return report(judge(commits, resolve_login), fork_point)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    commands = parser.add_subparsers(required=True)
    check_command = commands.add_parser('check', help='require a sign-off on every commit')
    check_command.add_argument('--base-sha', required=True,
                               help='the base commit of the pull request')
    check_command.add_argument('--head-sha', required=True,
                               help='the head commit of the pull request')
    check_command.add_argument('--repository',
                               help='owner/name, to look up the GitHub account of a commit '
                                    '(token from GITHUB_TOKEN)')
    arguments = parser.parse_args(argv)
    root = Path(__file__).resolve().parents[2]
    try:
        if arguments.repository is None:
            resolver = no_lookup
        else:
            resolver = github_login_resolver(arguments.repository,
                                             os.environ.get('GITHUB_TOKEN', ''))
        return check(root, arguments.base_sha, arguments.head_sha, resolver)
    except GateError as error:
        print('::error::%s' % escape_annotation(str(error)))
        return 2


if __name__ == '__main__':
    sys.exit(main())
