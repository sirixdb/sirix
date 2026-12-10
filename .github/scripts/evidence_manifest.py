#!/usr/bin/env python3
"""Bind the evidence a pull request cites to the commit it was produced on (CONV-307).

    evidence_manifest.py check (--base-sha SHA | --manifest PATH [--manifest PATH ...])
                               [--head SHA] [--ledger FILE] [--rerun]
        Judge every entry of the manifests the change adds or modifies (or of the named ones)
        against the head: fresh when produced on the head, or on a commit that differs from it only
        in neutral paths. `--rerun` also runs the cheap commands again and compares their status.
    evidence_manifest.py record --manifest PATH --id ID [--rerun] -- ARGV...
        Run ARGV in a clean working tree at the head and record its exit status.
    evidence_manifest.py record-ledger --manifest PATH --id ID --run RUN --arm ARM --commit SHA
                                       [--ledger FILE]
        Record a timed run of the results ledger. It is never run by this script.

The requirements, with their stable IDs, are CONV-307 (manifest, freshness, re-running, recording)
and CONV-308 (the `fail-before` entries `fail_before.py` writes) in spec/CONV-conventions.md; the
tests in `tests/test_evidence_manifest.py` are derived from them. Standard library only.
"""
import argparse
import io
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tokenize

EVIDENCE_DIRECTORY = '.github/evidence/'
SCHEMA = 1
COMMIT_ID = re.compile(r'[0-9a-f]{40}')
# A revision given on the command line (CONV-309): a hexadecimal object name, or a ref name built
# from an allow-list of characters that cannot begin an option and holds no revision syntax.
OBJECT_NAME = re.compile(r'[0-9a-f]{4,40}')
REF_NAME = re.compile(r'(?!.*\.\.)(?!.*//)(?!.*/\.)(?!.*\.lock(?:/|$))'
                      r'[A-Za-z0-9][A-Za-z0-9._/-]*(?<![./])')
NAME = re.compile(r'[a-z0-9][a-z0-9._-]*')
DIGITS = re.compile(r'\d+', re.ASCII)
RUN_ID = re.compile(r'\d{8}T\d{6}Z-[0-9a-f]{8}')
ARMS = ('baseline', 'candidate', 'head')
NEUTRAL_DIRECTORIES = (EVIDENCE_DIRECTORY, 'docs/', 'changelog.d/')
REGULAR_MODES = ('100644', '100755')
COMMAND = 'command'
LEDGER = 'ledger'
FAIL_BEFORE = 'fail-before'
PROVEN = 'proven'
VERDICTS = (PROVEN, 'passes-before', 'fails-at-head', 'no-result')
COMMON_FIELDS = ('id', 'kind', 'commit')
COUNT_FIELDS = ('head_tests', 'head_failed', 'head_skipped', 'base_tests', 'base_failed')
STATUS_FIELDS = ('head_exit', 'base_exit')
KIND_FIELDS = {
    COMMAND: ('argv', 'exit', 'rerun'),
    LEDGER: ('run', 'arm'),
    FAIL_BEFORE: ('base', 'task', 'filter', 'verdict') + STATUS_FIELDS + COUNT_FIELDS,
}
LEDGER_VARIABLE = 'SIRIX_BENCH_LEDGER'
STATE_VARIABLE = 'XDG_STATE_HOME'
LEDGER_STATE_DIRECTORY = 'sirix-bench'
# Ends git's option parsing, so that a value after it is never read as an option (CONV-309).
END_OF_OPTIONS = '--end-of-options'
PEEL = '^{commit}'


class EvidenceError(Exception):
    """Input the check cannot judge. It fails closed: exit status 2, never a pass."""


# --- git -------------------------------------------------------------------------------------

def git_bytes(root, *arguments):
    """One git invocation; a non-zero status fails closed."""
    # Literal pathspecs: a path is a path, never a glob that could match another file.
    command = ['git', '-C', str(root), '--no-pager', '--literal-pathspecs'] + list(arguments)
    completed = subprocess.run(command, capture_output=True)
    if completed.returncode != 0:
        raise EvidenceError('git %s failed with status %d: %s'
                            % (' '.join(arguments), completed.returncode,
                               completed.stderr.decode('utf-8', 'replace').strip()))
    return completed.stdout


def git(root, *arguments):
    try:
        return git_bytes(root, *arguments).decode('utf-8')
    except UnicodeDecodeError:
        raise EvidenceError('the output of "git %s" is not valid UTF-8' % ' '.join(arguments))


def require_commit(root, value, what):
    """A full lowercase commit ID that names a commit in this clone."""
    if isinstance(value, str) and COMMIT_ID.fullmatch(value):
        probe = subprocess.run(['git', '-C', str(root), 'cat-file', '-e', END_OF_OPTIONS,
                                value + PEEL], capture_output=True)
        if probe.returncode == 0:
            return value
        raise EvidenceError('%s %s is not a commit in this clone: push the commit the evidence '
                            'ran on, or record the evidence again on the head' % (what, value))
    raise EvidenceError('%s must be a full 40-character lowercase hexadecimal commit ID' % what)


def require_revision(value, what):
    """A revision from the command line: a hexadecimal object name or an allow-listed ref name,
    never anything git could read as an option or as revision syntax (CONV-309)."""
    if isinstance(value, str) and (OBJECT_NAME.fullmatch(value) or REF_NAME.fullmatch(value)):
        return value
    raise EvidenceError('%s must be a hexadecimal commit ID or a ref name made of letters, digits '
                        'and . _ / - that starts with a letter or digit: %r' % (what, value))


def confined(path, roots, what):
    """`path` with every link resolved, when it lies inside one of `roots` (CONV-309)."""
    resolved = os.path.realpath(path)
    for root in roots:
        base = os.path.realpath(root)
        # A whole-component prefix: `sirix-bench-other` is not inside `sirix-bench`.
        if resolved == base or resolved.startswith(os.path.join(base, '')):
            return resolved
    raise EvidenceError('%s %s resolves to %s, which is outside %s'
                        % (what, path, resolved, ' and '.join(str(root) for root in roots)))


def ledger_roots(root):
    """Where a results ledger may be read from: the repository, or the ledger's state
    directory under `$XDG_STATE_HOME` (default `~/.local/state`)."""
    state = os.environ.get(STATE_VARIABLE, '')
    if not os.path.isabs(state):
        state = os.path.join(os.path.expanduser('~'), '.local', 'state')
    return [str(root), os.path.join(state, LEDGER_STATE_DIRECTORY)]


def head_commit(root):
    return git(root, 'rev-parse', 'HEAD').strip()


def is_ancestor(root, older, newer):
    completed = subprocess.run(['git', '-C', str(root), 'merge-base', '--is-ancestor',
                                END_OF_OPTIONS, older, newer], capture_output=True)
    if completed.returncode not in (0, 1):
        raise EvidenceError('git merge-base --is-ancestor failed: %s'
                            % completed.stderr.decode('utf-8', 'replace').strip())
    return completed.returncode == 0


def blob_at(root, commit, path):
    """`(mode, bytes)` of a regular file at a commit, or None when it is absent or not a file."""
    listing = git_bytes(root, 'ls-tree', '-z', END_OF_OPTIONS, commit, '--', path).split(b'\0')[0]
    if not listing:
        return None
    meta, _, name = listing.partition(b'\t')
    mode, kind, object_id = meta.decode('ascii').split(' ')
    if kind != 'blob' or mode not in REGULAR_MODES or name.decode('utf-8') != path:
        return None
    return mode, git_bytes(root, 'cat-file', 'blob', END_OF_OPTIONS, object_id)


def changed_paths(root, older, newer, filters=None, pathspec=None):
    arguments = ['diff', '--name-only', '-z', '--no-renames', '--no-ext-diff', '--no-textconv']
    if filters is not None:
        arguments.append('--diff-filter=' + filters)
    arguments += [END_OF_OPTIONS, older, newer]
    if pathspec is not None:
        arguments += ['--', pathspec]
    return [field for field in git(root, *arguments).split('\0') if field]


def dirty_paths(root):
    """Tracked and untracked paths that differ from HEAD, outside the evidence directory."""
    output = git(root, 'status', '--porcelain=v1', '-z', '--untracked-files=all')
    paths = []
    fields = output.split('\0')
    index = 0
    while index < len(fields):
        field = fields[index]
        index += 1
        if not field:
            continue
        status, path = field[:2], field[3:]
        if status[0] in 'RC':
            index += 1  # the source path of a rename or copy follows as its own field
        if not path.startswith(EVIDENCE_DIRECTORY):
            paths.append(path)
    return paths


def require_clean(root, purpose):
    dirty = dirty_paths(root)
    if dirty:
        raise EvidenceError('%s needs a working tree equal to the head outside %s; these paths '
                            'differ: %s' % (purpose, EVIDENCE_DIRECTORY, ', '.join(sorted(dirty))))


# --- the manifest ----------------------------------------------------------------------------

def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def _is_count(value):
    return value is None or (_is_int(value) and value >= 0)


def validate_entry(entry, label):
    """Raise EvidenceError naming the manifest and the cause when an entry is not well formed."""
    if not isinstance(entry, dict):
        raise EvidenceError('%s: every entry must be an object' % label)
    name = entry.get('id')
    if not isinstance(name, str) or NAME.fullmatch(name) is None:
        raise EvidenceError('%s: an entry id must match %s' % (label, NAME.pattern))
    where = '%s:%s' % (label, name)
    kind = entry.get('kind')
    if kind not in KIND_FIELDS:
        raise EvidenceError('%s: unknown kind %r; the kinds are %s'
                            % (where, kind, ', '.join(KIND_FIELDS)))
    allowed = COMMON_FIELDS + KIND_FIELDS[kind]
    missing = [field for field in allowed if field not in entry]
    unknown = sorted(field for field in entry if field not in allowed)
    if missing:
        raise EvidenceError('%s: missing field(s) %s' % (where, ', '.join(missing)))
    if unknown:
        raise EvidenceError('%s: field(s) %s are not part of a %s entry'
                            % (where, ', '.join(unknown), kind))
    if not isinstance(entry['commit'], str) or COMMIT_ID.fullmatch(entry['commit']) is None:
        raise EvidenceError('%s: commit must be a full 40-character lowercase hexadecimal ID'
                            % where)
    problem = _kind_problem(kind, entry)
    if problem is not None:
        raise EvidenceError('%s: %s' % (where, problem))


def _kind_problem(kind, entry):
    if kind == COMMAND:
        argv = entry['argv']
        if not isinstance(argv, list) or not argv or not all(
                isinstance(part, str) for part in argv):
            return 'argv must be a non-empty list of strings'
        if not _is_int(entry['exit']):
            return 'exit must be an integer'
        if not isinstance(entry['rerun'], bool):
            return 'rerun must be true or false'
        return None
    if kind == LEDGER:
        if not isinstance(entry['run'], str) or RUN_ID.fullmatch(entry['run']) is None:
            return 'run must be a results-ledger run ID (YYYYMMDDTHHMMSSZ-xxxxxxxx)'
        if entry['arm'] not in ARMS:
            return 'arm must be one of %s' % ', '.join(ARMS)
        return None
    if not isinstance(entry['base'], str) or COMMIT_ID.fullmatch(entry['base']) is None:
        return 'base must be a full 40-character lowercase hexadecimal ID'
    for field in ('task', 'filter'):
        if not isinstance(entry[field], str) or not entry[field]:
            return '%s must be a non-empty string' % field
    if entry['verdict'] not in VERDICTS:
        return 'verdict must be one of %s' % ', '.join(VERDICTS)
    for field in STATUS_FIELDS:
        if entry[field] is not None and not _is_int(entry[field]):
            return '%s must be an integer or null' % field
    for field in COUNT_FIELDS:
        if not _is_count(entry[field]):
            return '%s must be a non-negative integer or null' % field
    return None


def parse_manifest(data, label):
    """Decode and validate one manifest's bytes."""
    try:
        manifest = json.loads(data.decode('utf-8'))
    except UnicodeDecodeError:
        raise EvidenceError('%s is not valid UTF-8' % label)
    except ValueError as error:
        raise EvidenceError('%s is not valid JSON: %s' % (label, error))
    if not isinstance(manifest, dict) or sorted(manifest) != ['entries', 'schema']:
        raise EvidenceError('%s must be an object with exactly "schema" and "entries"' % label)
    if not _is_int(manifest['schema']) or manifest['schema'] != SCHEMA:
        raise EvidenceError('%s: unknown schema %r; this check reads schema %d'
                            % (label, manifest['schema'], SCHEMA))
    entries = manifest['entries']
    if not isinstance(entries, list) or not entries:
        raise EvidenceError('%s: entries must be a non-empty list' % label)
    seen = set()
    for entry in entries:
        validate_entry(entry, label)
        if entry['id'] in seen:
            raise EvidenceError('%s: id %s appears twice' % (label, entry['id']))
        seen.add(entry['id'])
    return manifest


def read_manifest(path, label=None):
    label = str(path) if label is None else label
    try:
        data = Path(path).read_bytes()
    except OSError as error:
        raise EvidenceError('%s cannot be read: %s' % (label, error.strerror))
    return parse_manifest(data, label)


def load_manifest(root, path):
    """A manifest named on the command line; it must lie inside the repository (CONV-309)."""
    return read_manifest(confined(path, [root], 'manifest'), str(path))


def manifest_file_name_ok(name):
    stem = name[:-len('.json')] if name.endswith('.json') else None
    return stem is not None and NAME.fullmatch(name) is not None and \
        DIGITS.fullmatch(stem) is None


def manifest_target(root, path):
    """The manifest path a record writes: a well-named file directly under the directory."""
    directory = Path(root) / EVIDENCE_DIRECTORY
    resolved = Path(confined(path, [directory], 'manifest'))
    if resolved.parent != directory.resolve() or not manifest_file_name_ok(resolved.name):
        raise EvidenceError('a manifest is %s<name>.json, the name matching %s and not made of '
                            'digits only' % (EVIDENCE_DIRECTORY, NAME.pattern))
    return resolved


def upsert(manifest, entry):
    """Replace the entry with the same id, or append it."""
    entries = manifest['entries']
    for index, existing in enumerate(entries):
        if existing['id'] == entry['id']:
            entries[index] = entry
            return
    entries.append(entry)


def manifest_text(manifest):
    return json.dumps(manifest, indent=2) + '\n'


def write_entries(path, entries, existing=None):
    """Write entries into the manifest at `path`, starting from `existing` when given (the
    content read before the working tree moved), else from the file on disk."""
    if existing is None:
        existing = read_manifest(path) if Path(path).exists() else None
    manifest = existing if existing is not None else {'schema': SCHEMA, 'entries': []}
    for entry in entries:
        validate_entry(entry, str(path))
        upsert(manifest, entry)
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(manifest_text(manifest), encoding='utf-8')


# --- neutral changes -------------------------------------------------------------------------

def java_tokens(text):
    """The tokens of Java source with comments and whitespace removed, or None when a removed
    comment holds a Unicode escape or a comment or literal is unterminated.

    Whitespace or a comment between two operator characters is kept as one separator token,
    because it decides whether they form one operator (`- -` against `--`).
    """
    tokens = []
    index = 0
    length = len(text)
    separated = False
    while index < length:
        character = text[index]
        if character.isspace():
            separated = True
            index += 1
            continue
        if text.startswith('//', index) or text.startswith('/*', index):
            end = _comment_end(text, index)
            if end is None or '\\u' in text[index:end]:
                return None
            separated = True
            index = end
            continue
        end = _token_end(text, index)
        if end is None:
            return None
        token = text[index:end]
        if separated and tokens and _is_operator(tokens[-1]) and _is_operator(token):
            tokens.append(' ')
        tokens.append(token)
        separated = False
        index = end
    return tokens


def _comment_end(text, index):
    if text.startswith('//', index):
        end = text.find('\n', index)
        return len(text) if end < 0 else end
    end = text.find('*/', index + 2)
    return None if end < 0 else end + 2


def _token_end(text, index):
    character = text[index]
    if text.startswith('"""', index):
        return _literal_end(text, index + 3, '"""')
    if character in '"\'':
        end = _literal_end(text, index + 1, character)
        if end is None or '\n' in text[index:end]:
            return None
        return end
    if _is_word(character):
        end = index
        while end < len(text) and _is_word(text[end]):
            end += 1
        return end
    return index + 1


def _literal_end(text, index, closing):
    while index < len(text):
        if text[index] == '\\':
            index += 2
        elif text.startswith(closing, index):
            return index + len(closing)
        else:
            index += 1
    return None


def _is_word(character):
    return character.isalnum() or character in '_$'


def _is_operator(token):
    return len(token) == 1 and not _is_word(token) and token not in '"\''


def python_tokens(data):
    """The token sequence of Python source without comments and non-logical newlines, or None
    when the standard tokenizer cannot read it. Docstrings are strings and stay."""
    try:
        tokens = []
        for token in tokenize.tokenize(io.BytesIO(data).readline):
            if token.type in (tokenize.COMMENT, tokenize.NL, tokenize.ENCODING):
                continue
            text = '' if token.type == tokenize.NEWLINE else token.string
            tokens.append((token.type, text))
        return tokens
    except (tokenize.TokenError, SyntaxError, UnicodeDecodeError):
        return None


def comment_free_tokens(path, data):
    if path.endswith('.py'):
        return python_tokens(data)
    try:
        return java_tokens(data.decode('utf-8'))
    except UnicodeDecodeError:
        return None


def neutral_path(root, path, older, newer):
    """CONV-307 rules 1 to 3: is a change of `path` between two commits invisible to a build?"""
    if path.startswith(NEUTRAL_DIRECTORIES):
        return True
    if path.endswith('.md'):
        return 'src' not in path.split('/')
    if not path.endswith(('.java', '.py')):
        return False
    before = blob_at(root, older, path)
    after = blob_at(root, newer, path)
    if before is None or after is None or before[0] != after[0]:
        return False
    tokens = comment_free_tokens(path, before[1])
    return tokens is not None and tokens == comment_free_tokens(path, after[1])


def freshness(root, commit, head):
    """`(stale paths, neutral path count)` of the change from `commit` to `head`."""
    if commit == head:
        return [], 0
    paths = changed_paths(root, commit, head)
    stale = [path for path in paths if not neutral_path(root, path, commit, head)]
    return stale, len(paths) - len(stale)


# --- the kinds -------------------------------------------------------------------------------

def load_ledger(root, path):
    """The run rows of a results ledger, by run ID. A line that is not a JSON object fails
    closed; a ledger outside the repository and the ledger state directory is refused."""
    path = confined(path, ledger_roots(root), 'ledger')
    try:
        text = Path(path).read_bytes().decode('utf-8')
    except OSError as error:
        raise EvidenceError('ledger %s cannot be read: %s' % (path, error.strerror))
    except UnicodeDecodeError:
        raise EvidenceError('ledger %s is not valid UTF-8' % path)
    runs = {}
    for number, line in enumerate(text.splitlines(), start=1):
        try:
            row = json.loads(line)
        except ValueError:
            raise EvidenceError('ledger %s line %d is not JSON' % (path, number))
        if not isinstance(row, dict):
            raise EvidenceError('ledger %s line %d is not a JSON object' % (path, number))
        if row.get('kind') == 'run':
            runs[row.get('run')] = row
    return runs


def ledger_mismatch(entry, runs):
    """Why a ledger entry does not match its run row, or None when it does."""
    row = runs.get(entry['run'])
    if row is None:
        return 'run %s is not in the ledger' % entry['run']
    arms = row.get('arms')
    arm = arms.get(entry['arm']) if isinstance(arms, dict) else None
    if not isinstance(arm, dict):
        return 'run %s has no arm %s' % (entry['run'], entry['arm'])
    if arm.get('commit') != entry['commit']:
        return 'run %s measured %s on %s, not on %s' % (
            entry['run'], entry['arm'], arm.get('commit'), entry['commit'])
    if arm.get('dirty') is not False:
        return 'run %s measured %s on a dirty tree' % (entry['run'], entry['arm'])
    return None


def fail_before_holds(root, entry):
    """The reasons a fail-before entry does not prove its test (CONV-308); empty when it does."""
    problems = []
    if entry['verdict'] != PROVEN:
        problems.append('verdict is %s, not %s' % (entry['verdict'], PROVEN))
        return problems
    head_ran = entry['head_tests'] is not None and entry['head_skipped'] is not None and \
        entry['head_tests'] > entry['head_skipped']
    if entry['head_exit'] != 0 or not head_ran or entry['head_failed'] != 0:
        problems.append('the head arm did not pass: exit %s, %s test(s), %s skipped, %s failed'
                        % (entry['head_exit'], entry['head_tests'], entry['head_skipped'],
                           entry['head_failed']))
    if entry['base_failed'] is None or entry['base_failed'] < 1:
        problems.append('the base arm recorded no failing test')
    require_commit(root, entry['base'], 'base of %s' % entry['id'])
    if not is_ancestor(root, entry['base'], entry['commit']):
        problems.append('base %s is not an ancestor of %s' % (entry['base'], entry['commit']))
    return problems


def child_environment():
    """The environment of a command this script runs: never a timed recording."""
    environment = dict(os.environ)
    for variable in (LEDGER_VARIABLE, 'SIRIX_BENCH_TIER'):
        environment.pop(variable, None)
    return environment


def run_command(root, argv):
    """Run argv from the repository root with no shell; the status, or None when it cannot
    start."""
    try:
        return subprocess.run(argv, cwd=str(root), env=child_environment()).returncode
    except OSError:
        return None


def rerun_entry(root, entry):
    """Why a re-run of a command entry disagrees with the record, or None when it agrees."""
    status = run_command(root, entry['argv'])
    if status is None:
        return 'cannot start %s' % shlex.join(entry['argv'])
    if status != entry['exit']:
        return 're-run exited %d, the record says %d' % (status, entry['exit'])
    return None


# --- check -----------------------------------------------------------------------------------

def changed_manifests(root, base, head):
    """The manifests the change adds or modifies between the merge base and the head."""
    require_commit(root, base, '--base-sha')
    merge_base = git(root, 'merge-base', END_OF_OPTIONS, base, head).strip()
    found = []
    for path in changed_paths(root, merge_base, head, 'AM', EVIDENCE_DIRECTORY):
        name = path[len(EVIDENCE_DIRECTORY):]
        if not manifest_file_name_ok(name):
            raise EvidenceError('%s is not a manifest: a manifest is %s<name>.json, the name '
                                'matching %s and not made of digits only'
                                % (path, EVIDENCE_DIRECTORY, NAME.pattern))
        found.append((path, parse_manifest(
            git_bytes(root, 'show', END_OF_OPTIONS, head + ':' + path), path)))
    return found


def judge_entry(root, entry, head, runs, rerun):
    """`(problems, verdict text)` of one entry against the head."""
    require_commit(root, entry['commit'], 'commit of %s' % entry['id'])
    stale, neutral = freshness(root, entry['commit'], head)
    problems = []
    if stale:
        problems.append('stale: %d path(s) changed since %s: %s'
                        % (len(stale), entry['commit'], ', '.join(stale)))
    notes = []
    if entry['kind'] == LEDGER:
        if runs is None:
            notes.append('ledger row not read')
        else:
            mismatch = ledger_mismatch(entry, runs)
            if mismatch is not None:
                problems.append(mismatch)
    elif entry['kind'] == FAIL_BEFORE:
        problems.extend(fail_before_holds(root, entry))
    elif rerun and entry['rerun'] and not stale:
        disagreement = rerun_entry(root, entry)
        if disagreement is None:
            notes.append('re-run agrees')
        else:
            problems.append(disagreement)
    if entry['commit'] == head:
        verdict = 'fresh (the head)'
    else:
        verdict = 'fresh (%d neutral path(s) since %s)' % (neutral, entry['commit'])
    return problems, '; '.join([verdict] + notes)


def check(root, base, manifest_paths, head, ledger, rerun):
    head = require_commit(root, head if head is not None else head_commit(root), '--head')
    if manifest_paths:
        targets = [(str(path), load_manifest(root, path)) for path in manifest_paths]
    else:
        targets = changed_manifests(root, base, head)
    if not targets:
        print('no evidence manifest under %s is added or changed by this change: nothing to '
              'check' % EVIDENCE_DIRECTORY)
        return 0
    if rerun:
        if head_commit(root) != head:
            raise EvidenceError('--rerun runs at the head, but the checkout is not at %s' % head)
        require_clean(root, '--rerun')
    runs = load_ledger(root, ledger) if ledger else None
    failed = 0
    for label, manifest in targets:
        for entry in manifest['entries']:
            problems, verdict = judge_entry(root, entry, head, runs, rerun)
            where = '%s:%s' % (label, entry['id'])
            if problems:
                failed += 1
                for problem in problems:
                    print('::error file=%s::%s: %s' % (label, where, problem))
            else:
                print('%s: %s' % (where, verdict))
    if failed:
        print('%d evidence %s not hold for %s. Record the evidence again on the head, or see '
              'spec/CONV-conventions.md#conv-307--evidence-manifest-and-its-freshness-check for '
              'what counts as a neutral change.'
              % (failed, 'entry does' if failed == 1 else 'entries do', head))
        return 1
    print('every evidence entry holds for %s' % head)
    return 0


# --- record ----------------------------------------------------------------------------------

def record_command(root, path, name, argv, rerun):
    target = manifest_target(root, path)
    require_clean(root, 'record')
    head = head_commit(root)
    status = run_command(root, argv)
    if status is None:
        raise EvidenceError('cannot start %s' % shlex.join(argv))
    write_entries(target, [{'id': name, 'kind': COMMAND, 'commit': head, 'argv': list(argv),
                            'exit': status, 'rerun': rerun}])
    print('recorded %s: exit %d on %s' % (name, status, head))
    return 0


def record_ledger(root, path, name, run, arm, commit, ledger):
    target = manifest_target(root, path)
    entry = {'id': name, 'kind': LEDGER, 'commit': commit, 'run': run, 'arm': arm}
    validate_entry(entry, str(target))
    require_commit(root, commit, '--commit')
    if ledger:
        mismatch = ledger_mismatch(entry, load_ledger(root, ledger))
        if mismatch is not None:
            raise EvidenceError(mismatch)
    write_entries(target, [entry])
    print('recorded %s: ledger run %s, arm %s, on %s' % (name, run, arm, commit))
    return 0


def repository_root():
    return Path(__file__).resolve().parents[2]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    commands = parser.add_subparsers(dest='command', required=True)
    check_command = commands.add_parser('check', help='judge the evidence against the head')
    scope = check_command.add_mutually_exclusive_group(required=True)
    scope.add_argument('--base-sha', help='the base commit of the pull request')
    scope.add_argument('--manifest', action='append', help='a manifest to judge')
    check_command.add_argument('--head', help='the head commit (default: HEAD)')
    check_command.add_argument('--ledger', default=os.environ.get(LEDGER_VARIABLE),
                               help='a results ledger to match ledger entries against')
    check_command.add_argument('--rerun', action='store_true',
                               help='run the cheap commands again and compare their status')
    record_command_parser = commands.add_parser('record', help='run a command and record it')
    record_command_parser.add_argument('--manifest', required=True)
    record_command_parser.add_argument('--id', required=True)
    record_command_parser.add_argument('--rerun', action='store_true',
                                       help='mark the command cheap enough to run again')
    record_command_parser.add_argument('argv', nargs=argparse.REMAINDER)
    ledger_parser = commands.add_parser('record-ledger', help='record a timed ledger run')
    ledger_parser.add_argument('--manifest', required=True)
    ledger_parser.add_argument('--id', required=True)
    ledger_parser.add_argument('--run', required=True)
    ledger_parser.add_argument('--arm', required=True)
    ledger_parser.add_argument('--commit', required=True)
    ledger_parser.add_argument('--ledger', default=os.environ.get(LEDGER_VARIABLE))
    arguments = parser.parse_args(argv)
    root = repository_root()
    try:
        if arguments.command == 'check':
            return check(root, arguments.base_sha, arguments.manifest, arguments.head,
                         arguments.ledger, arguments.rerun)
        if arguments.command == 'record':
            command = arguments.argv[1:] if arguments.argv[:1] == ['--'] else arguments.argv
            if not command:
                raise EvidenceError('record needs the command to run after --')
            return record_command(root, arguments.manifest, arguments.id, command,
                                  arguments.rerun)
        return record_ledger(root, arguments.manifest, arguments.id, arguments.run,
                             arguments.arm, arguments.commit, arguments.ledger)
    except EvidenceError as error:
        print('::error::%s' % error)
        return 2


if __name__ == '__main__':
    sys.exit(main())
