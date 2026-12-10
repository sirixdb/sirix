"""A throwaway git repository for the evidence tooling tests, and the scripts loaded by path."""
import contextlib
import gc
import importlib.util
import io
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[1]
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))


def load(name):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / (name + '.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    sys.modules.setdefault(name, module)
    return module


evidence = load('evidence_manifest')

GIT = ['git', '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
       '-c', 'commit.gpgsign=false', '-c', 'init.defaultBranch=main', '-c', 'core.autocrlf=false']


class Repository:
    """A git repository in a temporary directory, removed by `close`."""

    def __init__(self):
        self.root = Path(tempfile.mkdtemp(prefix='evidence-fixture-'))
        self.git('init', '-q')

    def close(self):
        shutil.rmtree(str(self.root), ignore_errors=True)

    def git(self, *arguments):
        completed = subprocess.run(GIT + ['-C', str(self.root)] + list(arguments),
                                   capture_output=True, check=True)
        return completed.stdout.decode('utf-8').strip()

    def write(self, path, text, executable=False):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(text, bytes):
            target.write_bytes(text)
        else:
            target.write_text(text, encoding='utf-8')
        if executable:
            target.chmod(0o755)
        return target

    def remove(self, path):
        (self.root / path).unlink()

    def commit(self, message='change'):
        self.git('add', '-A')
        self.git('commit', '-q', '--allow-empty', '-m', message)
        return self.head()

    def head(self):
        return self.git('rev-parse', 'HEAD')

    def manifest(self, name, entries, schema=1):
        return self.write('.github/evidence/' + name,
                          json.dumps({'schema': schema, 'entries': entries}, indent=2) + '\n')


def command_entry(commit, name='unit', argv=None, status=0, rerun=False):
    return {'id': name, 'kind': 'command', 'commit': commit,
            'argv': argv if argv is not None else ['true'], 'exit': status, 'rerun': rerun}


def ledger_entry(commit, name='gate', run='20261123T101500Z-0123abcd', arm='candidate'):
    return {'id': name, 'kind': 'ledger', 'commit': commit, 'run': run, 'arm': arm}


def fail_before_entry(commit, base, name='fail-before-x', **overrides):
    entry = {'id': name, 'kind': 'fail-before', 'commit': commit, 'base': base,
             'task': ':core:test', 'filter': 'a.BTest', 'verdict': 'proven',
             'head_exit': 0, 'base_exit': 1, 'head_tests': 2, 'head_failed': 0,
             'head_skipped': 0, 'base_tests': 2, 'base_failed': 1}
    entry.update(overrides)
    return entry


def run_main(module, root, *arguments):
    """Run a script's main against a fixture repository; return (status, output)."""
    # Finalize what earlier tests left unreachable before capturing, so that a finalizer writing
    # to stderr (Python 3.14 warns for an HTTPError nobody closed) lands outside this output.
    gc.collect()
    output = io.StringIO()
    with patch.object(evidence, 'repository_root', return_value=Path(root)), \
            contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
        try:
            status = module.main(list(arguments))
        except SystemExit as error:
            status = error.code
    return status, output.getvalue()
