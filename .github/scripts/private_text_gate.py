#!/usr/bin/env python3
"""Refuse private text in the new content of a pull request. See docs/VERIFICATION.md.

Work done with local tooling leaves traces that belong to the machine a change was written on
rather than to the repository: absolute user directories, pooled worktree paths, task data
directories, and the vocabulary of the tooling itself. This check reads only what a pull request
*adds* - the lines it adds against the merge base with the target branch, the paths it creates,
and its own title and body - and refuses those traces before they are published. Whatever is
already in history is out of scope: removing it is a separate, reviewed change.

Requirements, with stable IDs. The tests in `tests/test_private_text_gate.py` are derived from
them, one test class per ID.

PTG-101 - absolute user paths in added lines
    An added line fails when it contains an absolute user directory followed by a name: the
    POSIX `/home/` and `/Users/` roots and the drive-letter Windows spelling of `Users`, each
    also inside a `file://` URL. The root must begin an absolute path, so a relative path that
    merely contains such a segment, and a web URL whose path contains one, do not fail. A name
    in angle brackets is a documentation placeholder, not a path, and never fails.

PTG-102 - new files under the top-level data directory
    A file the change adds whose first path component is the top-level data directory fails.
    Changing or deleting a file that is already there does not: task data that merged earlier
    is history, like any other existing content.

PTG-103 - vocabulary in added lines, matched after normalization
    An added line fails when its normalized form contains a normalized term of the tracked term
    file. Normalization case-folds and drops every character that is not alphanumeric, so
    `Foo-Bar`, `foo_bar`, `FOOBAR` and `foo bar` all match the term `foobar`: whitespace is no
    boundary either, and a term written as one word is refused however it is broken up. The
    normalization is deliberately aggressive, which is what PTG-108 exists for. The term file is
    the list a maintainer extends; it carries one term per line, and a line whose first non-blank
    character is `#` is a comment, as is a blank line.

PTG-104 - the pull request's own title and body
    The title and the body are scanned with the rules above, as the text the pull request adds.
    Their hits are reported against the labels `pull-request-title` and `pull-request-body`.

PTG-105 - new content only
    The scanned surface is the lines added between the merge base of the base commit and HEAD,
    the paths added in that range, and the title and body. An occurrence that is already in
    history, and a line the change does not touch, never fail - not even in a file the change
    edits. What is judged is committed content: an uncommitted working tree is not the pull
    request. A file that moves is new at its new path, so its whole content is added there: the
    conservative reading, because the check can then not miss a line that moves into a new file,
    and PTG-108 is the escape when a move really carries old text.

PTG-106 - fail closed
    A base commit that is not a full lowercase hexadecimal commit ID, a git invocation that
    fails, an unresolvable merge base, a diff or a title/body file that is not valid UTF-8, a
    missing or empty term file, and a malformed allow-list line each fail the check with a
    message naming the cause (exit status 2) rather than passing; for a malformed rule line the
    message names the file and the line number, and for a file that cannot be read or decoded,
    which text it was. Missing arguments are refused by the command line itself, which also
    exits 2. A file git reports as binary has no scannable lines: it is skipped explicitly and
    listed by path, and skipping it stops no other file from being scanned. Only git's own
    marker line marks a file binary, never a line of its content that reads like one.

PTG-107 - output
    Every hit is reported as `<path>:<line>: <rule ID> <reason> (matched: <token>)`, with line 0
    for a rule about the path itself, and as a GitHub annotation on that file and line. Only the
    matched token is echoed, never the rest of the line. The summary names the scanned surface -
    how many files, added lines, added paths and skipped binary files - so a scan that saw
    nothing cannot look like a clean result.

PTG-108 - an explicit escape, and the rule files themselves
    An allow-list file suppresses hits by exact `<path> <token>` pair, one per line, with `#`
    comments as in the term file: there is no pattern, no directory and no rule-wide skip.
    Neither field holds whitespace, because no token the check reports does: a term is
    normalized, and a path match stops at the first separator or space. An entry that suppresses
    nothing is reported and does not fail. The term file and the allow-list file are the rule
    rather than content, so their own lines are not scanned; they are reviewed as what they are,
    a change to the rule.

PTG-109 - the gate is proven to see content
    For every term of the shipped term file and every path shape of PTG-101, a test plants the
    token into the scanned surface and requires the check to fail. A gate that scans nothing
    passes everything, so passing is only ever evidence together with these tests. Repository
    configuration cannot blind it either: a configured external diff driver, textconv filter,
    forced colour, context width or rename policy does not change what the check reads.
"""
import argparse
from dataclasses import dataclass
from pathlib import Path
import re
import subprocess
import sys

TERMS_FILE = '.github/private-text-terms.txt'
ALLOWLIST_FILE = '.github/private-text-allowlist.txt'
# The rule files are the rule, not content: scanning them would flag the vocabulary they define.
RULE_FILES = (TERMS_FILE, ALLOWLIST_FILE)
DATA_DIRECTORY = 'data'
TITLE_LABEL = 'pull-request-title'
BODY_LABEL = 'pull-request-body'
COMMENT = '#'
COMMIT_ID = re.compile(r'[0-9a-f]{40}')
HUNK_HEADER = re.compile(r'@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@')
# An absolute user directory followed by a name. The roots are spelled as they occur on each
# platform; a name stops at a separator, whitespace, a quote, a pipe or an angle bracket, so a
# `<name>` placeholder in documentation is not a path. The lookbehind keeps the root at the start
# of an absolute path: `example.com/home/page` and `cache/home/page` are not user directories,
# while a `file://` URL and a drive-letter prefix are - this comment is itself an example, since
# the gate refuses every spelling that names somebody, and none that names `<name>`.
USER_PATH = re.compile(r'(?<![\w.~-])((?:/home/|/Users/|\\[Uu]sers\\)[^/\\\s<>"\'`|]+)')
PATH_RULE = 'PTG-101'
PATH_REASON = 'absolute user directory path'
DATA_RULE = 'PTG-102'
DATA_REASON = 'new file under the top-level %s/ directory' % DATA_DIRECTORY
TERM_RULE = 'PTG-103'
TERM_REASON = 'term of ' + TERMS_FILE
BINARY_MARKER = 'Binary files '
BINARY_SUFFIX = ' differ'
REMEDY = ('Private text belongs outside the repository. Rewrite the added line without the '
          'machine-local path or the term, or - for a genuine false positive - add the exact '
          '"<path> <token>" pair to ' + ALLOWLIST_FILE + ' in the same change, where a reviewer '
          'sees it. The rules and their IDs are documented in ' +
          'docs/VERIFICATION.md#private-text-gate.')


class GateError(Exception):
    """Input the check cannot scan. It fails closed: never a pass."""


@dataclass(frozen=True)
class Hit:
    """One refusal: where it is, which rule refused it, and the matched token alone."""
    path: str
    line: int
    rule: str
    reason: str
    token: str


@dataclass(frozen=True)
class Surface:
    """What the check actually looked at, so an empty scan is visible in the log."""
    files: int
    added_lines: int
    added_paths: int
    binary: tuple


def normalize(text):
    """Case-fold and drop every character that is not alphanumeric, whitespace included."""
    return ''.join(character for character in text.casefold() if character.isalnum())


def read_text(path, what):
    """Read one UTF-8 file, failing closed on bytes that are not UTF-8 and on a missing file."""
    try:
        return Path(path).read_bytes().decode('utf-8')
    except OSError as error:
        raise GateError('%s: %s cannot be read: %s' % (what, path, error.strerror))
    except UnicodeDecodeError:
        raise GateError('%s: %s is not valid UTF-8, so its content cannot be scanned'
                        % (what, path))


def load_terms(root):
    """The normalized terms of the term file, sorted and deduplicated, as the report orders
    them. A missing or empty file fails closed."""
    text = read_text(root / TERMS_FILE, 'term file')
    terms = []
    for number, line in enumerate(text.split('\n'), start=1):
        if not line.strip() or line.lstrip().startswith(COMMENT):
            continue
        term = normalize(line)
        if not term:
            raise GateError('%s line %d: a term must hold at least one alphanumeric character'
                            % (TERMS_FILE, number))
        terms.append(term)
    if not terms:
        raise GateError('%s holds no term: the check would refuse nothing' % TERMS_FILE)
    return tuple(sorted(set(terms)))


def load_allowlist(root):
    """The exact `<path> <token>` pairs that are allowed. A malformed line fails closed."""
    path = root / ALLOWLIST_FILE
    if not path.exists():
        return ()
    pairs = []
    for number, line in enumerate(read_text(path, 'allow-list').split('\n'), start=1):
        if not line.strip() or line.lstrip().startswith(COMMENT):
            continue
        fields = line.split()
        if len(fields) != 2:
            raise GateError('%s line %d: an entry is "<path> <token>", the path and then the '
                            'exact token it allows there, neither holding whitespace'
                            % (ALLOWLIST_FILE, number))
        pairs.append((fields[0], fields[1]))
    return tuple(pairs)


def scan_line(path, number, text, terms):
    """Every hit of one line: user paths first, then the vocabulary, in the terms' own order."""
    hits = [Hit(path, number, PATH_RULE, PATH_REASON, match.group(1))
            for match in USER_PATH.finditer(text)]
    normalized = normalize(text)
    hits.extend(Hit(path, number, TERM_RULE, TERM_REASON, term)
                for term in terms if term in normalized)
    return hits


def scan_text(path, text, terms):
    """Every hit of a whole text, numbering its lines from one."""
    hits = []
    for number, line in enumerate(text.split('\n'), start=1):
        hits.extend(scan_line(path, number, line, terms))
    return hits


def added_lines(diff):
    """The lines a unified diff adds, as `(line number in the new file, text)` pairs."""
    found = []
    number = None
    for line in diff.split('\n'):
        header = HUNK_HEADER.match(line)
        if header is not None:
            number = int(header.group(1))
        elif number is None:
            continue
        elif line.startswith('+'):
            found.append((number, line[1:]))
            number += 1
    return found


def is_binary(diff):
    """git reports a file it cannot diff as text with one line and no hunk."""
    return any(line.startswith(BINARY_MARKER) and line.endswith(BINARY_SUFFIX)
               for line in diff.split('\n'))


def under_data_directory(path):
    return path.split('/')[0] == DATA_DIRECTORY and '/' in path


def _git(root, *arguments):
    """One git invocation. A non-zero status or non-UTF-8 output fails closed."""
    command = ['git', '-C', str(root), '--no-pager'] + list(arguments)
    completed = subprocess.run(command, capture_output=True)
    if completed.returncode != 0:
        raise GateError('%s failed with status %d: %s'
                        % (' '.join(arguments), completed.returncode,
                           completed.stderr.decode('utf-8', 'replace').strip()))
    try:
        return completed.stdout.decode('utf-8')
    except UnicodeDecodeError:
        raise GateError('the output of "%s" is not valid UTF-8, so it cannot be scanned'
                        % ' '.join(arguments))


def merge_base(root, base):
    """The commit the pull request diverged from. An unresolvable base fails closed."""
    if COMMIT_ID.fullmatch(base) is None:
        raise GateError('--base-sha must be a full 40-character lowercase hexadecimal commit hash')
    return _git(root, 'merge-base', base, 'HEAD').strip()


def changed_paths(root, base, filters):
    """The paths of the range that `filters` selects. A rename is an addition plus a deletion."""
    output = _git(root, 'diff', '--name-only', '-z', '--no-renames',
                  '--diff-filter=' + filters, base, 'HEAD')
    return [field for field in output.split('\0') if field]


def file_diff(root, base, path):
    """The unified diff of one path, with no context, so every reported line is an added one.

    `--no-color`, `--no-ext-diff` and `--no-textconv` keep repository configuration from
    deciding what the check sees: colour codes would hide the `+` of an added line, and an
    external diff driver or a textconv filter would replace the content. Limiting the diff to one
    path leaves git no second path to pair a rename with, so a renamed file is diffed as the new
    file it is at that path (PTG-105).
    """
    return _git(root, 'diff', '--unified=0', '--no-color', '--no-ext-diff',
                '--no-textconv', base, 'HEAD', '--', path)


def scan_range(root, base, terms):
    """Scan the added lines and the added paths of `base..HEAD`. Returns `(hits, surface)`."""
    hits = []
    binary = []
    scanned_files = 0
    scanned_lines = 0
    added = changed_paths(root, base, 'A')
    for path in added:
        if under_data_directory(path):
            hits.append(Hit(path, 0, DATA_RULE, DATA_REASON, DATA_DIRECTORY + '/'))
    for path in changed_paths(root, base, 'ACMT'):
        if path in RULE_FILES:
            continue
        diff = file_diff(root, base, path)
        if is_binary(diff):
            binary.append(path)
            continue
        scanned_files += 1
        for number, text in added_lines(diff):
            scanned_lines += 1
            hits.extend(scan_line(path, number, text, terms))
    return hits, Surface(scanned_files, scanned_lines, len(added), tuple(binary))


def scan_pull_request_text(title_file, body_file, terms):
    """Scan the pull request's own title and body, each when its file was given."""
    hits = []
    for path, label in ((title_file, TITLE_LABEL), (body_file, BODY_LABEL)):
        if path is None:
            continue
        hits.extend(scan_text(label, read_text(path, label), terms))
    return hits


def apply_allowlist(hits, allowlist):
    """Split the hits into the ones that stand and the allow-list entries that matched nothing."""
    allowed = set(allowlist)
    standing = [hit for hit in hits if (hit.path, hit.token) not in allowed]
    matched = {(hit.path, hit.token) for hit in hits}
    return standing, tuple(entry for entry in allowlist if entry not in matched)


def describe(hit):
    return '%s:%d: %s %s (matched: %s)' % (hit.path, hit.line, hit.rule, hit.reason, hit.token)


def report(hits, unused, surface):
    """Print the surface, every hit and every unused allow-list entry; return the exit status."""
    print('scanned %d file(s), %d added line(s), %d added path(s)'
          % (surface.files, surface.added_lines, surface.added_paths))
    for path in surface.binary:
        print('skipped binary file %s: it has no scannable text' % path)
    for entry in unused:
        print('note: %s allows "%s %s", which nothing in this change matched'
              % (ALLOWLIST_FILE, entry[0], entry[1]))
    if not hits:
        print('no private text in the added content')
        return 0
    for hit in hits:
        print('::error file=%s,line=%d::%s' % (hit.path, max(hit.line, 1), describe(hit)))
    print(REMEDY)
    return 1


def check(root, base, title_file, body_file):
    """Refuse private text in everything this change adds."""
    terms = load_terms(root)
    allowlist = load_allowlist(root)
    hits, surface = scan_range(root, merge_base(root, base), terms)
    hits.extend(scan_pull_request_text(title_file, body_file, terms))
    standing, unused = apply_allowlist(hits, allowlist)
    return report(standing, unused, surface)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    commands = parser.add_subparsers(required=True)
    check_command = commands.add_parser('check', help='refuse private text in the added content')
    check_command.add_argument('--base-sha', required=True,
                               help='the base commit of the pull request')
    check_command.add_argument('--pr-title-file',
                               help='a file holding the pull request title, scanned as well')
    check_command.add_argument('--pr-body-file',
                               help='a file holding the pull request body, scanned as well')
    arguments = parser.parse_args(argv)
    root = Path(__file__).resolve().parents[2]
    try:
        return check(root, arguments.base_sha, arguments.pr_title_file, arguments.pr_body_file)
    except GateError as error:
        print('::error::%s' % error)
        return 2


if __name__ == '__main__':
    sys.exit(main())
