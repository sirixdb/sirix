"""Packing, profile training and the deliberate break of a release artifact (OPS-101 to 103, OPS-106)."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest
import zipfile

from release_fixture import run_alone


RELEASE = Path(__file__).resolve().parents[3] / 'tests/release'

# Fails like an instrumented tool can fail, and records what it was asked to do.
INSTRUMENTED = '#!' + sys.executable + r''' -I
import hashlib, json, os, signal, sys
from http.server import BaseHTTPRequestHandler, HTTPServer
fault = os.environ.get('FAULT', '')
arguments = sys.argv[1:]
option = '-XX:ProfilesDumpFile='
profile = [a[len(option):] for a in arguments if a.startswith(option)][0]
log = open(os.environ['CALLS'], 'a')

def dump():
    if fault != 'no-profile':
        open(profile, 'w').write('' if fault == 'empty-profile' else '{}')

def record(*entry):
    print(json.dumps(entry), file=log, flush=True)

if '-l' in arguments:
    command = arguments[arguments.index('-l') + 2:]
    if '-df' in command:
        data = open(command[command.index('-df') + 1], 'rb').read()
        if command[1] == 'json':
            json.loads(data)
        record('data', hashlib.sha256(data).hexdigest())
    record(command[0], command[-1])
    dump()
    sys.exit(3 if fault == 'fails' and command[0] == 'update' else 0)

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *arguments):
        pass
    def answer(self):
        body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
        if self.path != '/health':
            record(self.command, self.path.split('?')[0])
        self.send_response(500 if fault == 'fails' and self.path.endswith('/revert') else 200)
        self.send_header('Content-Length', '0')
        self.end_headers()
    do_GET = do_PUT = do_POST = answer

def stop(signum, frame):
    dump()
    os._exit(1 if fault == 'unclean-stop' else 143)

signal.signal(signal.SIGTERM, stop)
port = json.load(open(arguments[arguments.index('-conf') + 1]))['port']
HTTPServer(('127.0.0.1', port), Handler).serve_forever()
'''


class ScriptCase(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        self.tools = self.directory / 'tools'
        self.tools.mkdir()
        (self.directory / 'tmp').mkdir()

    def tool(self, path, text):
        path.parent.mkdir(exist_ok=True, parents=True)
        path.write_text(text)
        path.chmod(0o755)
        return path

    def run_script(self, name, *arguments, **environment):
        path = f'{self.tools}{os.pathsep}{os.environ["PATH"]}'
        run, left = run_alone([str(RELEASE / name), *map(str, arguments)],
                              {**os.environ, 'PATH': path, 'TMPDIR': str(self.directory / 'tmp'), **environment})
        self.assertEqual('', left, 'the script leaves no process behind')
        return run


class PackageTest(ScriptCase):
    def setUp(self):
        super().setUp()
        self.build = self.directory / 'build'
        self.tool(self.build / 'sirix-cli', '#!/bin/sh\necho started\n')
        (self.build / 'libjsvml.so').write_text('library')
        (self.build / 'default.iprof').write_text('{}')
        self.needs('2.17 2.34')

    def needs(self, versions):
        lines = '\n'.join(f'0000 g DF *UND* 0000 (GLIBC_{version}) symbol' for version in versions.split())
        self.tool(self.tools / 'objdump', f"#!/bin/sh\ncat <<'E'\n{lines}\nE\n")

    def package(self, binary='sirix-cli', version='1.0.0-beta8'):
        return self.run_script('package-native.sh', self.build, binary, version, self.directory / 'out')

    def test_the_archive_holds_the_program_its_libraries_and_the_licence(self):
        run = self.package()
        self.assertEqual(0, run.returncode, run.stderr)
        archive = self.directory / 'out/sirix-cli-1.0.0-beta8-linux-x64.tar.gz'
        self.assertEqual(f'{archive}\n', run.stdout)
        with tarfile.open(archive) as tar:
            root = 'sirix-cli-1.0.0-beta8-linux-x64'
            self.assertEqual({root, f'{root}/sirix-cli', f'{root}/libjsvml.so', f'{root}/LICENSE'},
                             set(tar.getnames()))
            tar.extractall(self.directory / 'unpacked', filter='data')
        started = subprocess.run([str(self.directory / 'unpacked' / root / 'sirix-cli')], cwd='/', check=True,
                                 capture_output=True, text=True)
        self.assertEqual('started\n', started.stdout)

    def test_the_checksum_has_the_sha256sum_format(self):
        self.package()
        archive = self.directory / 'out/sirix-cli-1.0.0-beta8-linux-x64.tar.gz'
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        self.assertEqual(f'{digest}  {archive.name}\n', Path(f'{archive}.sha256').read_text())

    def test_a_newer_glibc_than_promised_is_refused(self):
        for versions in ['2.34 2.35', '2.4 2.38', '3.0']:
            with self.subTest(versions):
                self.needs(versions)
                run = self.package()
                self.assertEqual(1, run.returncode)
                self.assertIn(f'needs glibc {versions.split()[-1]}', run.stderr)
                self.assertFalse((self.directory / 'out').exists())

    def test_versions_compare_as_numbers(self):
        self.needs('2.9 2.33 2.2.5')
        self.assertEqual(0, self.package().returncode)

    def test_what_is_no_release_binary_is_refused(self):
        self.needs('')
        self.assertEqual(1, self.package().returncode, 'no glibc version')
        self.tool(self.tools / 'objdump', '#!/bin/sh\nexit 1\n')
        self.assertEqual(1, self.package().returncode, 'no dynamic executable')
        self.assertEqual(1, self.package(binary='sirix-rest-api').returncode, 'not built')
        self.assertEqual(2, self.package(binary='sirix-shell').returncode)
        self.assertEqual(2, self.package(version='../1').returncode)
        self.assertEqual(2, self.run_script('package-native.sh').returncode)


class TrainTest(ScriptCase):
    def train(self, binary, fault='', output='profiles'):
        executable = self.tool(self.directory / 'build' / binary, INSTRUMENTED)
        self.calls = self.directory / f'{output}.calls'
        self.calls.touch()
        return self.run_script('train-profile.sh', executable, self.directory / output, FAULT=fault,
                               CALLS=str(self.calls), TRAIN_RECORDS='50', TRAIN_ROUNDS='2')

    def recorded(self):
        return [json.loads(line) for line in self.calls.read_text().splitlines()]

    def test_the_command_line_workload_covers_the_documented_operations(self):
        run = self.train('sirix-cli')
        self.assertEqual(0, run.returncode, run.stderr)
        calls = self.recorded()
        self.assertEqual({'data', 'create', 'query', 'update', 'resource-history'}, {call[0] for call in calls})
        queries = [call[1] for call in calls if call[0] == 'query']
        for part in ['group by', 'order by', 'sum(', 'count(', 'jn:diff', 'sdb:commit', '/product']:
            self.assertTrue(any(part in query for query in queries), part)
        self.assertFalse([query for query in queries if 'DOC' in query])
        self.assertEqual(sorted(str(p) for p in (self.directory / 'profiles').iterdir()),
                         sorted(run.stdout.strip().split(',')))

    def test_the_server_workload_covers_the_documented_operations(self):
        run = self.train('sirix-rest-api')
        self.assertEqual(0, run.returncode, run.stderr)
        self.assertEqual({('PUT', '/shop/products'), ('PUT', '/shop-xml/products'), ('POST', '/'),
                          ('GET', '/shop/products/diff'), ('GET', '/shop/products'), ('GET', '/shop/products/history'),
                          ('GET', '/shop-xml/products'), ('POST', '/shop/products/revert')},
                         {tuple(call) for call in self.recorded()})
        self.assertEqual(str(self.directory / 'profiles/rest.iprof'), run.stdout.strip())

    def test_the_input_is_the_same_on_every_run(self):
        data = []
        for output in ['first', 'second']:
            self.train('sirix-cli', output=output)
            data.append([call for call in self.recorded() if call[0] == 'data'])
        self.assertEqual(2, len(data[0]))
        self.assertEqual(data[0], data[1])

    def test_a_failure_never_yields_a_profile_list(self):
        for binary, fault in [('sirix-cli', 'fails'), ('sirix-cli', 'no-profile'), ('sirix-cli', 'empty-profile'),
                              ('sirix-rest-api', 'fails'), ('sirix-rest-api', 'no-profile'),
                              ('sirix-rest-api', 'unclean-stop')]:
            with self.subTest(binary=binary, fault=fault):
                run = self.train(binary, fault, f'{binary}-{fault}')
                self.assertEqual((1, ''), (run.returncode, run.stdout))
                self.assertIn('Training failed', run.stderr)

    def test_old_profiles_are_not_reused(self):
        (self.directory / 'profiles').mkdir()
        (self.directory / 'profiles/old.iprof').write_text('{}')
        run = self.train('sirix-cli')
        self.assertEqual(2, run.returncode)
        self.assertEqual([], self.recorded())


class BreakTest(ScriptCase):
    def test_a_broken_archive_fails_the_smoke_test_and_nothing_before_it(self):
        root = self.directory / 'sirix-cli-1.0.0-linux-x64'
        self.tool(root / 'sirix-cli', '#!/bin/sh\n' + '# padding\n' * 1000)
        archive = self.directory / f'{root.name}.tar.gz'
        with tarfile.open(archive, 'w:gz') as tar:
            tar.add(root, arcname=root.name)
        before = archive.read_bytes()
        self.assertEqual(0, self.run_script('break-artifact.sh', archive).returncode)
        self.assertNotEqual(before, archive.read_bytes())
        subprocess.run(['sha256sum', '--check', '--strict', f'{archive.name}.sha256'], cwd=self.directory, check=True,
                       capture_output=True)
        run = self.run_script('smoke.sh', archive)
        self.assertEqual(1, run.returncode)
        self.assertIn('FAIL', run.stderr)

    def test_a_broken_jar_keeps_its_metadata_and_loses_its_classes(self):
        folder = self.directory / 'jars/io/sirix/sirix-query/1.0.0'
        folder.mkdir(parents=True)
        names = ['sirix-query-1.0.0.jar', 'sirix-query-1.0.0-sources.jar', 'sirix-query-1.0.0-javadoc.jar']
        for name in names:
            with zipfile.ZipFile(folder / name, 'w') as jar:
                jar.writestr('io/sirix/Query.class', 'code')
        (folder / 'sirix-query-1.0.0.pom').write_text('<project/>')
        self.assertEqual(0, self.run_script('break-artifact.sh', f'maven:{self.directory}/jars').returncode)
        contents = [zipfile.ZipFile(folder / name).namelist() for name in names]
        self.assertEqual([['rehearsal'], ['io/sirix/Query.class'], ['io/sirix/Query.class']], contents)
        self.assertEqual('<project/>', (folder / 'sirix-query-1.0.0.pom').read_text())

    def test_a_broken_image_replaces_the_reference(self):
        self.tool(self.tools / 'docker', f'#!/bin/sh\necho "$@" > {self.directory}/call\n'
                                         f'for last; do :; done\ncat "$last/Dockerfile" > {self.directory}/Dockerfile\n')
        self.assertEqual(0, self.run_script('break-artifact.sh', 'image:rehearsal:latest').returncode)
        self.assertIn('--tag rehearsal:latest', (self.directory / 'call').read_text())
        self.assertEqual('FROM rehearsal:latest\nENTRYPOINT ["false"]\nCMD []\n',
                         (self.directory / 'Dockerfile').read_text())

    def test_what_cannot_be_broken_is_an_error(self):
        for target in ['', 'notes.txt', 'missing.tar.gz', 'image:', f'maven:{self.directory}']:
            with self.subTest(target):
                self.assertNotEqual(0, self.run_script('break-artifact.sh', target).returncode)


if __name__ == '__main__':
    unittest.main()
