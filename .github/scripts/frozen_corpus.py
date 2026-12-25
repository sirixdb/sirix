#!/usr/bin/env python3
"""Keep the frozen stores of earlier releases unchanged. See FMT-408 in spec/FMT-disk-format.md.

Each directory below CORPUS holds the archives of one release and SHA256SUMS. `check` fails when a
pull request adds, changes, renames or removes a file of a release directory that its base already
has, and when a release directory does not match its own SHA256SUMS. A new release directory is
allowed: that is how the maintainer freezes a release.
"""
import argparse
import hashlib
from pathlib import Path
import re
import subprocess
import sys

CORPUS = 'bundles/sirix-core/src/test/resources/format/corpus'
SUMS = 'SHA256SUMS'
SUM_LINE = re.compile(r'([0-9a-f]{64})  ([^/\\]+)\Z')


def git(root, *arguments):
    """Return the NUL-separated output of a git command."""
    output = subprocess.run(['git', *arguments], cwd=root, check=True, capture_output=True).stdout
    return [part for part in output.decode('utf-8').split('\0') if part]


def release_of(path):
    """The release directory a path lies in, or None for a file directly below CORPUS."""
    release, separator, _ = path[len(CORPUS) + 1:].partition('/')
    return release if separator else None


def changed_frozen_files(root, base):
    """What HEAD changes in the release directories that exist where it left `base`."""
    fork = subprocess.run(['git', 'merge-base', base, 'HEAD'], cwd=root, check=True,
                          capture_output=True, text=True).stdout.strip()
    frozen = {release_of(path) for path in git(root, 'ls-tree', '-r', '-z', '--name-only', fork,
                                               '--', CORPUS)} - {None}
    # Without rename detection a renamed file is a removed and an added one; both are refused.
    fields = git(root, 'diff', '--no-renames', '--name-status', '-z', fork, 'HEAD', '--', CORPUS)
    return ['%s: a frozen file is never changed (%s)' % (path, status)
            for status, path in zip(fields[::2], fields[1::2]) if release_of(path) in frozen]


def wrong_sums(root):
    """Where a release directory and its list of digests disagree."""
    problems = []
    corpus = Path(root) / CORPUS
    for release in sorted(path for path in corpus.glob('*') if path.is_dir()):
        name = '%s/%s' % (CORPUS, release.name)
        sums = release / SUMS
        if not sums.is_file():
            problems.append('%s: has no %s' % (name, SUMS))
            continue
        listed = {}
        for line in sums.read_text(encoding='utf-8').splitlines():
            match = SUM_LINE.match(line)
            if match is None or match.group(2) in listed:
                problems.append('%s/%s: unusable line %r' % (name, SUMS, line))
            else:
                listed[match.group(2)] = match.group(1)
        actual = {path.relative_to(release).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
                  for path in release.rglob('*') if path.is_file() and path != sums}
        for file in sorted(listed.keys() | actual.keys()):
            if file not in actual:
                problems.append('%s/%s: is listed and missing' % (name, file))
            elif file not in listed:
                problems.append('%s/%s: is not listed' % (name, file))
            elif listed[file] != actual[file]:
                problems.append('%s/%s: does not have the listed digest' % (name, file))
    return problems


def main(arguments=None):
    """Run the check; exit 1 when a frozen file changed or a digest is wrong."""
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest='command', required=True)
    check = commands.add_parser('check', help='refuse a change of a frozen file')
    check.add_argument('--base-sha', required=True, help='the base commit of the pull request')
    check.add_argument('--root', default='.', help='the repository')
    options = parser.parse_args(arguments)
    problems = changed_frozen_files(options.root, options.base_sha) + wrong_sums(options.root)
    for problem in problems:
        print(problem, file=sys.stderr)
    if not problems:
        print('No frozen file changed.')
    return 1 if problems else 0


if __name__ == '__main__':
    sys.exit(main())
