"""A scratch Git repository for the tests of `spec_trace.py`."""
import contextlib
import importlib.util
import io
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

TOOLS = Path(__file__).resolve().parents[1]
REPOSITORY = TOOLS.parents[1]
FIXTURE = Path(__file__).resolve().parent / 'fixtures/repository'
ISSUE = 'https://github.com/sirixdb/sirix/issues/1359'

_SPEC = importlib.util.spec_from_file_location('spec_trace', TOOLS / 'spec_trace.py')
spec_trace = importlib.util.module_from_spec(_SPEC)
sys.modules['spec_trace'] = spec_trace
_SPEC.loader.exec_module(spec_trace)

FIELDS = {'Level': 'MUST', 'Status': 'partial', 'Since': '1.0', 'Code': 'none',
          'Verified by': 'none', 'Evidence class': 'code+test', 'Gap/note': 'none'}

PULL_REQUEST = """
on:
  pull_request:
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - run: ./gradlew :demo:test
"""


def requirement(name, title='A requirement', text='It MUST hold.', without=(), **fields):
    """The Markdown of one requirement; `without` drops fields, keywords replace them."""
    values = {**FIELDS, **{key.replace('_', ' '): value for key, value in fields.items()}}
    lines = [f'### {name} — {title}', '']
    lines += [f'- **{key}:** {value}' for key, value in values.items() if key not in without]
    return '\n'.join(lines + ['', text, '', ''])


def java_test(body, annotations='', name='SampleTest', header='', package='demo'):
    """A JUnit test class in `package` with `annotations` on the type."""
    return (f'package {package};\n\n{header}\n{annotations}\nfinal class {name} {{\n{body}\n}}\n')


class RepositoryTestCase(unittest.TestCase):
    """Each test owns a repository holding one module, `:demo`, and one chapter, `FIX`."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name) / 'repository'
        self.root.mkdir()
        self.output = Path(directory.name) / 'output'
        self.git('init', '-q', '-b', 'main')
        self.git('config', 'user.name', 'Test')
        self.git('config', 'user.email', 'test@example.invalid')
        self.git('config', 'commit.gpgsign', 'false')
        self.write('settings.gradle', "include(':demo')\n"
                                      "project(':demo').projectDir = file('bundles/demo')\n")
        self.write('bundles/demo/build.gradle', 'test {\n    useJUnitPlatform()\n}\n')
        self.write('.github/workflows/ci.yml', PULL_REQUEST)
        self.write('spec/RETIRED.md', '# Retired specification IDs\n')
        self.write('spec/waivers.yml', 'schema: 1\nbacklog: open\nwaivers: []\n')
        self.chapter(requirement('FIX-101'))

    def git(self, *arguments):
        return subprocess.run(['git', '-C', str(self.root), *arguments], check=True,
                              capture_output=True, text=True).stdout.strip()

    def commit(self):
        self.git('add', '-A')
        self.git('commit', '-q', '--allow-empty', '-m', 'state')
        return self.git('rev-parse', 'HEAD')

    def write(self, path, text):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding='utf-8')
        return path

    def use_fixture(self):
        """Replace the default content with the committed fixture repository."""
        for path in self.root.iterdir():
            if path.name != '.git':
                shutil.rmtree(path) if path.is_dir() else path.unlink()
        shutil.copytree(FIXTURE, self.root, dirs_exist_ok=True)

    def chapter(self, *blocks, name='FIX-fixture.md', tail=''):
        self.write(f'spec/{name}', f'# {name[:3]} — Chapter\n\n## Requirements\n\n'
                   + ''.join(blocks) + tail)

    def jvm_source(self, text, name='SampleTest', language='java'):
        suffix = {'java': 'java', 'kotlin': 'kt'}[language]
        return self.write(f'bundles/demo/src/test/{language}/demo/{name}.{suffix}', text)

    def analyze(self, **options):
        return spec_trace.analyze(self.root, **options)

    def coverage(self, name='FIX-101', **options):
        """`(coverage, [(test, lane class, reason)])` the report gives a requirement."""
        record, = [record for record in self.analyze(**options)['requirements']
                   if record['id'] == name]
        return record['coverage'], [(test['name'], test['class'], test['reason'])
                                    for test in record['tests']]

    def defects(self, **options):
        return [(defect['rule'], defect['file'], defect['line'])
                for defect in self.analyze(**options)['defects']]

    def rules(self, **options):
        return sorted({defect['rule'] for defect in self.analyze(**options)['defects']})

    def run_main(self, *arguments):
        """`(exit status, standard output, standard error)` of one command line."""
        with contextlib.redirect_stdout(io.StringIO()) as out, \
                contextlib.redirect_stderr(io.StringIO()) as err:
            status = spec_trace.main([arguments[0], '--root', str(self.root), *arguments[1:]])
        return status, out.getvalue(), err.getvalue()
