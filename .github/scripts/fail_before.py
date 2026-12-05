#!/usr/bin/env python3
"""Prove that named regression tests fail before the change and pass after it (CONV-308).

    fail_before.py --base REF --manifest PATH --test :PROJECT:TASK FILTER [--test ...]
                   [--heap SIZE]

Each test runs at the head (it must pass) and then at the merge base with only the head's test
sources applied (it must fail), and both arms' exit statuses and result counts are written into
the evidence manifest as `fail-before` entries (CONV-307). The script runs in the operator's
checkout, one Gradle invocation at a time; `SIRIX_BUILD_LIMITER`, when set, is prefixed to every
invocation so a machine's build limiter decides when each one starts. It never runs timed work.

The requirements are CONV-308 in spec/CONV-conventions.md; `tests/test_fail_before.py` is derived
from them. Standard library only.
"""
import argparse
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
from xml.etree import ElementTree

# A sibling script, found through the path inserted here.
sys.path.insert(0, str(Path(__file__).resolve().parent))
import evidence_manifest  # noqa: E402
from evidence_manifest import EvidenceError  # noqa: E402

LIMITER_VARIABLE = 'SIRIX_BUILD_LIMITER'
TASK = re.compile(r':([a-z][a-z0-9-]*):([a-z][A-Za-z0-9]*)')
FILTER = re.compile(r'[A-Za-z_$*][A-Za-z0-9_$.*]*')
TIMED_WORDS = ('bench', 'jmh', 'perf', 'timed')
HEAP = re.compile(r'([1-9]\d*)([mg])', re.ASCII)
PROJECT_DIRECTORY = re.compile(
    r"""project\(\s*['"]:([a-z][a-z0-9-]*)['"]\s*\)\.projectDir\s*=\s*file\(\s*['"]([^'"]+)['"]\s*\)""")
INCLUDE = re.compile(r"""include\(\s*['"]:([a-z][a-z0-9-]*)['"]\s*\)""")
TEST_SOURCE = ('src', 'test')
PEEL = evidence_manifest.PEEL
NO_RESULT = 'no-result'


class Test:
    """One named regression test: a Gradle test task and a `--tests` filter."""

    def __init__(self, project, task, test_filter, directory):
        self.project = project
        self.task = task
        self.filter = test_filter
        self.directory = directory

    @property
    def task_path(self):
        return ':%s:%s' % (self.project, self.task)

    def results_directory(self, root):
        return Path(root) / self.directory / 'build' / 'test-results' / self.task


class Outcome:
    """What one arm of one test observed. Counts are None when the run left no results."""

    def __init__(self, status, tests=None, failed=None, skipped=None):
        self.status = status
        self.tests = tests
        self.failed = failed
        self.skipped = skipped

    @property
    def has_results(self):
        return self.tests is not None and self.tests > 0

    @property
    def passes(self):
        return self.status == 0 and self.has_results and self.failed == 0 and \
            self.tests > self.skipped

    @property
    def fails(self):
        return self.has_results and self.failed > 0


def project_directories(root):
    """Project name to directory, as settings.gradle declares them."""
    text = (Path(root) / 'settings.gradle').read_text(encoding='utf-8')
    directories = {name: name for name in INCLUDE.findall(text)}
    for name, directory in PROJECT_DIRECTORY.findall(text):
        if name in directories:
            directories[name] = directory
    return directories


def parse_test(task_path, test_filter, directories):
    """Validate one named test; refuse a project the build does not have and any timed task."""
    match = TASK.fullmatch(task_path)
    if match is None:
        raise EvidenceError('%s is not a Gradle task path of the form :<project>:<task>'
                            % task_path)
    project, task = match.groups()
    lowered = task_path.lower()
    timed = [word for word in TIMED_WORDS if word in lowered]
    if timed:
        raise EvidenceError('%s names timed work (%s); the proof runs no timed work'
                            % (task_path, ', '.join(timed)))
    if not (task == 'test' or task.endswith('Test')):
        raise EvidenceError('%s is not a test task: the name must end in test or Test'
                            % task_path)
    if project not in directories:
        raise EvidenceError('settings.gradle includes no project %s' % project)
    if FILTER.fullmatch(test_filter) is None:
        raise EvidenceError('%r is not a test filter: a class, a method or a pattern with *'
                            % test_filter)
    return Test(project, task, test_filter, directories[project])


def is_test_source(path):
    parts = path.split('/')
    return any(parts[index:index + 2] == list(TEST_SOURCE) for index in range(len(parts) - 1))


def test_source_changes(root, base, head):
    """`(written, removed)`: the test sources the change adds or modifies, and the ones it
    deletes, between the merge base and the head."""
    written = [path for path in evidence_manifest.changed_paths(root, base, head, 'AMT')
               if is_test_source(path)]
    removed = [path for path in evidence_manifest.changed_paths(root, base, head, 'D')
               if is_test_source(path)]
    return written, removed


def limiter_prefix():
    value = os.environ.get(LIMITER_VARIABLE, '')
    return shlex.split(value) if value.strip() else []


def gradle_command(test, heap):
    return limiter_prefix() + [
        './gradlew', '--no-daemon', '--console=plain', '-Dorg.gradle.jvmargs=-Xmx2g',
        '-PtestHeapMin=512m', '-PtestHeapMax=' + heap,
        test.task_path, '--rerun', '--tests', test.filter]


def read_results(directory):
    """Sum the JUnit XML reports of a results directory; None when there are none."""
    reports = sorted(Path(directory).glob('TEST-*.xml')) if Path(directory).is_dir() else []
    if not reports:
        return None
    tests = failed = skipped = 0
    for report in reports:
        try:
            suite = ElementTree.parse(str(report)).getroot()
            tests += int(suite.get('tests', '0'))
            failed += int(suite.get('failures', '0')) + int(suite.get('errors', '0'))
            skipped += int(suite.get('skipped', '0'))
        except (ElementTree.ParseError, ValueError):
            raise EvidenceError('%s is not a readable JUnit report' % report)
    return tests, failed, skipped


def run_arm(root, test, heap):
    """Run one test once, from an empty results directory, and read what it left."""
    results = test.results_directory(root)
    shutil.rmtree(str(results), ignore_errors=True)
    command = gradle_command(test, heap)
    print('running %s' % shlex.join(command), flush=True)
    try:
        status = subprocess.run(command, cwd=str(root),
                                env=evidence_manifest.child_environment()).returncode
    except OSError as error:
        raise EvidenceError('cannot start %s: %s' % (command[0], error.strerror))
    counts = read_results(results)
    if counts is None:
        return Outcome(status)
    return Outcome(status, *counts)


def classify(head, base):
    """The verdict of one test from its two arms, in the order CONV-308 gives."""
    if not head.has_results:
        return NO_RESULT
    if not head.passes:
        return 'fails-at-head'
    if base is None or not base.has_results:
        return NO_RESULT
    if not base.fails:
        return 'passes-before'
    return evidence_manifest.PROVEN


def entry_id(test):
    """A manifest id unique per task and filter, so two tests never replace each other."""
    words = '%s-%s-%s' % (test.project, test.task, test.filter)
    return 'fail-before-' + re.sub(r'[^a-z0-9._]+', '-', words.lower()).strip('-')


def entry_for(test, head_commit, base_commit, head, base):
    base = base if base is not None else Outcome(None)
    return {
        'id': entry_id(test),
        'kind': evidence_manifest.FAIL_BEFORE, 'commit': head_commit, 'base': base_commit,
        'task': test.task_path, 'filter': test.filter, 'verdict': classify(head, base),
        'head_exit': head.status, 'base_exit': base.status,
        'head_tests': head.tests, 'head_failed': head.failed, 'head_skipped': head.skipped,
        'base_tests': base.tests, 'base_failed': base.failed,
    }


def starting_point(root):
    """The branch to return to, or the head commit when the checkout is detached. A commit is
    peeled (`^{commit}`) so that a branch named like the commit ID is never checked out instead."""
    branch = subprocess.run(['git', '-C', str(root), 'symbolic-ref', '-q', '--short', 'HEAD'],
                            capture_output=True)
    name = branch.stdout.decode('utf-8').strip()
    return name if branch.returncode == 0 and name else evidence_manifest.head_commit(root) + PEEL


def apply_base(root, base, head, written, removed):
    """Set the working tree to the base with the head's test sources applied."""
    # Peeled throughout: `git checkout` takes a branch whose name equals a commit ID before the
    # commit.
    evidence_manifest.git(root, 'checkout', '-q', '-f', '--detach', base + PEEL)
    if written:
        evidence_manifest.git(root, 'checkout', '-q', head + PEEL, '--', *written)
    if removed:
        evidence_manifest.git(root, 'rm', '-q', '-f', '--ignore-unmatch', '--', *removed)


def heap_size(value):
    """The test JVM heap, rebuilt from its number and unit so that nothing else of the value
    reaches the Gradle command line (CONV-309)."""
    match = HEAP.fullmatch(value) if isinstance(value, str) else None
    if match:
        return '%d%s' % (int(match.group(1)), 'g' if match.group(2) == 'g' else 'm')
    raise EvidenceError('--heap must be a size such as 2g or 1536m')


def prove(root, base_ref, manifest_path, specifications, heap):
    target = evidence_manifest.manifest_target(root, manifest_path)
    tests = [parse_test(task, test_filter, project_directories(root))
             for task, test_filter in specifications]
    heap = heap_size(heap)
    base_ref = evidence_manifest.require_revision(base_ref, '--base')
    evidence_manifest.require_clean(root, 'the fail-before proof')
    head = evidence_manifest.head_commit(root)
    base = evidence_manifest.git(root, 'merge-base', evidence_manifest.END_OF_OPTIONS, base_ref,
                                 head).strip()
    if base == head:
        raise EvidenceError('the merge base of %s is the head: there is no change to prove'
                            % base_ref)
    written, removed = test_source_changes(root, base, head)
    if not written and not removed:
        raise EvidenceError('the change touches no test source (a path under src/test): there '
                            'is no regression test to prove')
    existing = evidence_manifest.read_manifest(target) if target.exists() else None
    origin = starting_point(root)
    head_outcomes = [run_arm(root, test, heap) for test in tests]
    base_outcomes = [None] * len(tests)
    if any(outcome.passes for outcome in head_outcomes):
        print('moving the working tree to %s; if this process is killed, restore it with: '
              'git checkout -f %s' % (base, origin), flush=True)
        try:
            apply_base(root, base, head, written, removed)
            base_outcomes = [run_arm(root, test, heap) if outcome.passes else None
                             for test, outcome in zip(tests, head_outcomes)]
        finally:
            evidence_manifest.git(root, 'checkout', '-q', '-f', origin)
    entries = [entry_for(test, head, base, head_outcome, base_outcome)
               for test, head_outcome, base_outcome in zip(tests, head_outcomes, base_outcomes)]
    evidence_manifest.write_entries(target, entries, existing)
    for entry in entries:
        print('%s %s: %s (head exit %s, base exit %s)' % (
            entry['task'], entry['filter'], entry['verdict'], entry['head_exit'],
            entry['base_exit']))
    return 0 if all(entry['verdict'] == evidence_manifest.PROVEN for entry in entries) else 1


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    parser.add_argument('--base', required=True, help='the target branch, as a ref or commit')
    parser.add_argument('--manifest', required=True,
                        help='the evidence manifest the entries are written into')
    parser.add_argument('--test', nargs=2, action='append', required=True,
                        metavar=('TASK', 'FILTER'), help='a test task path and a --tests filter')
    parser.add_argument('--heap', default='2g', help='the test JVM heap (default 2g)')
    arguments = parser.parse_args(argv)
    try:
        return prove(evidence_manifest.repository_root(), arguments.base, arguments.manifest,
                     arguments.test, arguments.heap)
    except EvidenceError as error:
        print('::error::%s' % error)
        return 2


if __name__ == '__main__':
    sys.exit(main())
