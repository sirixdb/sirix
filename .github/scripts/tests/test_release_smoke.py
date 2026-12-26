"""The release smoke test accepts a working artifact and names the step a broken one fails (OPS-104).

The artifacts are stand-ins that speak the documented protocol of the command-line tool and of the
REST server. Each case breaks one thing a user would notice.
"""
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest

from release_fixture import run_alone


ROOT = Path(__file__).resolve().parents[3]
SMOKE = ROOT / 'tests/release/smoke.sh'

# State lives on disk, as it does for the real tools: every process starts from what the last left.
ENGINE = r'''
import json, os, signal, sys, time
from datetime import datetime, timedelta, timezone
FAULT = os.environ.get('FAULT', '')
KEYBOARD = {'id': 1, 'name': 'keyboard', 'price': 49.9}
MOUSE = {'id': 2, 'name': 'mouse', 'price': 19.9}
MONITOR = {'id': 3, 'name': 'monitor', 'price': 199}

def compact(value):
    return json.dumps(value, separators=(',', ':'))

class Store:
    def __init__(self, path):
        self.path = path
        self.revisions = json.load(open(path)) if os.path.exists(path) else []
    def commit(self, content, message=''):
        at = datetime(2026, 12, 22, 12, 0, tzinfo=timezone.utc) + timedelta(microseconds=1500 * len(self.revisions))
        if FAULT == 'equal-timestamps':
            at = datetime(2026, 12, 22, 12, 0, tzinfo=timezone.utc)
        stamp = at.isoformat().replace('+00:00', 'Z')
        if FAULT == 'local-timestamps':
            stamp = stamp.replace('Z', '+01:00')
        self.revisions.append({'at': stamp, 'content': content, 'message': message})
        self.save()
    def save(self):
        json.dump(self.revisions, open(self.path, 'w'))
    def revert(self, target):
        if FAULT == 'revert-does-nothing':
            self.commit(self.revisions[-1]['content'], 'undo')
        elif FAULT == 'revert-truncates':
            first = self.revisions[0]
            self.revisions = [first, first]
            self.commit(first['content'], 'undo')
        else:
            self.commit(self.revisions[target - 1]['content'], 'undo')
    def read(self, revision=None):
        return self.revisions[(revision or len(self.revisions)) - 1]['content']
    def query(self):
        name = 'keyboard' if FAULT == 'wrong-query-result' else 'mouse'
        return compact({'rest': [{'revisionNumber': 1, 'revisionTimestamp': self.revisions[0]['at'],
                                  'revision': {'name': name}}]})
    def history(self):
        entries = [{'revision': n + 1, 'revisionTimestamp': r['at'], 'author': 'admin', 'commitMessage': r['message']}
                   for n, r in enumerate(self.revisions)]
        return compact({'history': entries[::-1]})
'''

CLI = '#!' + sys.executable + ' -I\n' + ENGINE + r'''
args = sys.argv[1:]
assert args[0] == '-l'
location, command, rest = args[1], args[2], args[3:]
store = Store(location + '.json')
revision = int(rest[rest.index('-rev') + 1]) if '-rev' in rest else None
if FAULT == 'does-not-start':
    sys.exit(127)
if FAULT == 'hangs' and command == 'update':
    time.sleep(60)
if command == 'create':
    store.commit(json.loads(rest[rest.index('-d') + 1]))
elif command == 'update':
    store.commit([MONITOR] + store.read())
    print(json.dumps(store.read(), indent=2))
elif command == 'resource-history':
    print(store.history())
elif rest[-1].startswith('for '):
    print(store.query())
elif rest[-1].startswith('jn:diff'):
    change = {'nodeKey': 10, 'insertPositionNodeKey': 1, 'insertPosition': 'asFirstChild', 'path': '/[0]',
              'type': 'jsonFragment', 'data': compact(MONITOR)}
    print(compact({'rest': [{'database': 'shop', 'resource': 'products', 'old-revision': 1, 'new-revision': 2,
                             'diffs': [] if FAULT == 'empty-diff' else [{'insert': change}]}]}))
elif rest[-1].startswith('sdb:commit'):
    store.revert(revision)
    print(compact({'rest': [len(store.revisions)]}))
else:
    print(compact(store.read(revision)))
    if FAULT == 'extra-output':
        print('debug: done')
if FAULT == 'fails-after-output' and command == 'resource-history':
    sys.exit(1)
'''

SERVER = '#!' + sys.executable + ' -I\n' + ENGINE + r'''
import socketserver
from http.server import BaseHTTPRequestHandler
from urllib.parse import parse_qs, urlsplit
home = [a.split('=', 1)[1] for a in sys.argv if a.startswith('-Duser.home=')][0]
conf = json.load(open(sys.argv[sys.argv.index('-conf') + 1]))
assert 'io.sirix.rest.SirixVerticle' in sys.argv and conf['auth.mode'] == 'none' and conf['use.http'] is True
data = os.path.join(home, 'data.json')
restarted = os.path.exists(data)
if FAULT == 'does-not-start' or (FAULT == 'does-not-restart' and restarted):
    sys.exit('cannot start')
if FAULT == 'loses-data' and restarted:
    os.remove(data)
if FAULT == 'never-answers':
    time.sleep(60)
store = Store(data)
if FAULT == 'rewrites-history' and restarted:
    store.revisions[0]['at'] = '2026-12-22T11:59:59Z'

def stop(signum, frame):
    if FAULT == 'ignores-sigterm':
        return
    if FAULT != 'silent-stop':
        print('INFO Graceful shutdown complete', flush=True)
    os._exit(0 if FAULT == 'wrong-exit-status' else 143)

signal.signal(signal.SIGTERM, stop)

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass
    def answer(self, status, text):
        body = text.encode()
        self.send_response(status)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def body(self):
        return json.loads(self.rfile.read(int(self.headers['Content-Length'])))
    def do_PUT(self):
        store.commit(self.body())
        self.answer(200 if FAULT == 'wrong-status' else 201, compact(store.read()))
    def do_POST(self):
        body = self.body()
        if FAULT == 'hangs':
            time.sleep(60)
        if self.path.endswith('/revert'):
            head = len(store.revisions)
            store.revert(body['targetRevision'])
            self.answer(201, compact({'revision': head + 1, 'previousHead': head}))
        elif body['query'].startswith('insert'):
            store.commit(store.read() + [MONITOR])
            self.answer(200, compact({'rest': []}))
        else:
            self.answer(200, store.query())
    def do_GET(self):
        url = urlsplit(self.path)
        if url.path == '/health':
            self.answer(200, compact({'status': 'DEGRADED' if FAULT == 'unhealthy' else 'UP'}))
        elif url.path.endswith('/diff'):
            change = {'nodeKey': 10, 'insertPositionNodeKey': 6, 'insertPosition': 'asRightSibling', 'path': '/[2]',
                      'type': 'jsonFragment'}
            self.answer(200, compact({'database': 'shop', 'resource': 'products', 'old-revision': 1, 'new-revision': 2,
                                      'diffs': [] if FAULT == 'empty-diff' else [{'insert': change}]}))
        elif not store.revisions:
            self.answer(404, 'no such resource')
        elif url.path.endswith('/history'):
            self.answer(200, store.history())
        else:
            self.answer(200, compact(store.read(int(parse_qs(url.query).get('revision', ['0'])[0]))))

class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

Server(('127.0.0.1', conf['port']), Handler).serve_forever()
'''


# The docker commands the smoke test uses. The "image" is the server program; a container is a
# directory with its data, its log and, once it ended, its exit status.
DOCKER = '#!' + sys.executable + r''' -I
import json, os, pathlib, random, signal, subprocess, sys, time
state = pathlib.Path(os.environ['DOCKER_STATE'])
fault = os.environ.get('FAULT', '')
command, last = sys.argv[1], sys.argv[-1]
box = state / 'container'
running = lambda: (box / 'pid').exists() and not (box / 'status').exists()

if command == 'image':
    sys.exit(0 if (state / 'pulled').exists() else 1)
elif command == 'pull':
    if last != 'sirixdb/sirix@sha256:1234':
        sys.exit('manifest unknown')
    (state / 'pulled').touch()
elif command == 'create':
    assert 'SIRIX_AUTH_MODE=none' in sys.argv and last == 'sirixdb/sirix@sha256:1234'
    box.mkdir()
    (box / 'port').write_text(str(random.randrange(20000, 32000)))
    (box / 'conf.json').write_text(json.dumps({'port': int((box / 'port').read_text()), 'use.http': True,
                                               'auth.mode': 'none'}))
    print('container')
elif command == 'start':
    if fault == 'cannot-start':
        sys.exit('no such executable in the image')
    (box / 'status').unlink(missing_ok=True)
    supervise = 'server=$1; shift; "$server" "$@" >>log 2>&1 & echo $! >pid; wait $!; echo $? >status'
    subprocess.Popen(['sh', '-c', supervise, 'sh', str(state / 'server'), f'-Duser.home={box}',
                      'io.sirix.rest.SirixVerticle', '-conf', 'conf.json'], cwd=box, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    while not (box / 'pid').exists() or not (box / 'pid').read_text():
        time.sleep(0.01)
elif command == 'port':
    if not running():
        sys.exit('no public port')
    print('127.0.0.1:' + (box / 'port').read_text())
elif command == 'inspect':
    print(str(running()).lower() if 'Running' in sys.argv[3] else (box / 'status').read_text().strip())
elif command == 'kill':
    assert sys.argv[2:4] == ['--signal', 'TERM']
    os.kill(int((box / 'pid').read_text()), signal.SIGTERM)
elif command == 'logs':
    print((box / 'log').read_text())
elif command == 'rm':
    if running():
        assert '-f' in sys.argv
        os.kill(int((box / 'pid').read_text()), signal.SIGKILL)
    box.rename(state / 'removed')
else:
    sys.exit(f'unexpected docker {command}')
'''


class Artifact(unittest.TestCase):
    name = None
    program = None

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)

    def archive(self, executable=True, root=None, case='case'):
        base = f'{self.name}-1.2.3-linux-x64'
        folder = self.directory / case / (root or base)
        folder.mkdir(parents=True)
        program = folder / self.name
        program.write_text(self.program)
        program.chmod(0o755 if executable else 0o644)
        archive = folder.parent / f'{base}.tar.gz'
        with tarfile.open(archive, 'w:gz') as tar:
            tar.add(folder, arcname=folder.name)
        return archive

    def smoke(self, artifact, fault='', **environment):
        temporary = Path(tempfile.mkdtemp(dir=self.directory))
        run, left = run_alone([str(SMOKE), str(artifact)],
                              {**os.environ, 'FAULT': fault, 'TMPDIR': str(temporary), 'SMOKE_TIMEOUT': '4',
                               'SMOKE_STOP_TIMEOUT': '2', **environment})
        self.assertEqual('', left, 'the test leaves no process behind')
        self.assertEqual([], list(temporary.iterdir()), 'the test leaves no files behind')
        return run

    def assert_blocked(self, cases):
        """Each case: the fault, the step that must fail, and what the report must show."""
        with ThreadPoolExecutor(max_workers=6) as pool:
            runs = [pool.submit(self.smoke, self.archive(case=fault), fault) for fault, *_ in cases]
        for (fault, step, *evidence), run in zip(cases, runs):
            with self.subTest(fault):
                run = run.result()
                self.assertEqual(1, run.returncode, run.stdout + run.stderr)
                self.assertIn(f'FAIL: {self.name}-1.2.3-linux-x64.tar.gz: {step}:', run.stderr)
                for shown in evidence:
                    self.assertIn(shown, run.stderr)
                self.assertNotIn('PASS', run.stdout)


class CommandLineToolTest(Artifact):
    name = 'sirix-cli'
    program = CLI

    def test_working_tool_passes_every_step(self):
        run = self.smoke(self.archive())
        self.assertEqual(0, run.returncode, run.stderr)
        steps = [line.rsplit(': ', 1)[1] for line in run.stdout.splitlines() if line.startswith('ok: ')]
        self.assertEqual(['store', 'read', 'query', 'change', 'diff', 'revert', 'read the head after the revert',
                          'read revision 1', 'read revision 2', 'history'], steps)
        self.assertIn('PASS', run.stdout.splitlines()[-1])

    def test_faults_are_blocked_and_named(self):
        self.assert_blocked([
            ('does-not-start', 'store', 'exit status 127'),
            ('extra-output', 'read', 'debug: done'),
            ('wrong-query-result', 'query', '"name":"mouse"', '"name":"keyboard"'),
            ('hangs', 'change', 'no result within 4 seconds'),
            ('empty-diff', 'diff', '"diffs":[]'),
            ('revert-does-nothing', 'read the head after the revert', 'monitor'),
            ('revert-truncates', 'read revision 2'),
            ('fails-after-output', 'history', 'exit status 1'),
            ('equal-timestamps', 'history', 'timestamps do not increase'),
            ('local-timestamps', 'query', '+01:00'),
        ])


class RestServerTest(Artifact):
    name = 'sirix-rest-api'
    program = SERVER

    def test_working_server_passes_every_step_and_the_restart(self):
        run = self.smoke(self.archive())
        self.assertEqual(0, run.returncode, run.stderr)
        steps = [line.rsplit(': ', 1)[1] for line in run.stdout.splitlines() if line.startswith('ok: ')]
        reads = ['read the head after the revert', 'read revision 1', 'read revision 2', 'history', 'stop']
        self.assertEqual(['start', 'store', 'query', 'change', 'diff', 'revert', *reads, 'start', *reads], steps)

    def test_faults_are_blocked_and_named(self):
        self.assert_blocked([
            ('does-not-start', 'start', 'ended before it answered', 'cannot start'),
            ('never-answers', 'start', 'no answer within 4 seconds'),
            ('unhealthy', 'start', 'DEGRADED'),
            ('wrong-status', 'store', 'expected status 201, got 200'),
            ('hangs', 'query', 'request failed', 'timed out'),
            ('wrong-query-result', 'query', '"name":"keyboard"'),
            ('empty-diff', 'diff', '"diffs":[]'),
            ('revert-does-nothing', 'read the head after the revert', 'monitor'),
            ('revert-truncates', 'read revision 2'),
            ('equal-timestamps', 'history', 'timestamps do not increase'),
            ('ignores-sigterm', 'stop', 'still running 2 seconds after SIGTERM'),
            ('wrong-exit-status', 'stop', 'expected exit status 143 after SIGTERM, got 0'),
            ('silent-stop', 'stop', 'did not report a graceful shutdown'),
            ('does-not-restart', 'start', 'ended before it answered'),
            ('loses-data', 'read the head after the revert', 'expected status 200, got 404'),
            ('rewrites-history', 'history', 'changed over the restart'),
        ])


class ContainerImageTest(Artifact):
    """The image runs the same round trip; only starting, stopping and the log are docker's."""

    def smoke_image(self, fault='', reference='sirixdb/sirix@sha256:1234'):
        state = Path(tempfile.mkdtemp(dir=self.directory))
        for name, program in [('docker', DOCKER), ('server', SERVER)]:
            (state / name).write_text(program)
            (state / name).chmod(0o755)
        run = self.smoke(f'image:{reference}', fault, DOCKER_STATE=str(state),
                         PATH=f'{state}{os.pathsep}{os.environ["PATH"]}')
        self.assertFalse((state / 'container').exists(), 'the test leaves no container behind')
        return run

    def test_working_image_passes_every_step_and_the_restart(self):
        run = self.smoke_image()
        self.assertEqual(0, run.returncode, run.stderr)
        steps = [line.rsplit(': ', 1)[1] for line in run.stdout.splitlines() if line.startswith('ok: ')]
        self.assertEqual((2, 2, 17), (steps.count('start'), steps.count('stop'), len(steps)))

    def test_faults_are_blocked_and_named(self):
        for fault, step, evidence in [
            ('cannot-start', 'start', 'the container does not start'),
            ('does-not-start', 'start', 'cannot start'),
            ('wrong-query-result', 'query', '"name":"keyboard"'),
            ('ignores-sigterm', 'stop', 'still running 2 seconds after SIGTERM'),
            ('wrong-exit-status', 'stop', 'expected exit status 143 after SIGTERM, got 0'),
            ('silent-stop', 'stop', 'did not report a graceful shutdown'),
            ('loses-data', 'read the head after the revert', 'got 404'),
        ]:
            with self.subTest(fault):
                run = self.smoke_image(fault)
                self.assertEqual(1, run.returncode, run.stdout + run.stderr)
                self.assertIn(f'FAIL: image:sirixdb/sirix@sha256:1234: {step}:', run.stderr)
                self.assertIn(evidence, run.stderr)

    def test_an_image_that_cannot_be_pulled_is_blocked(self):
        run = self.smoke_image(reference='sirixdb/sirix@sha256:0000')
        self.assertEqual(1, run.returncode)
        self.assertIn('start: the image cannot be pulled', run.stderr)


class LeftoverTest(unittest.TestCase):
    """The harness itself: a process a script leaves behind is reported, and is gone afterwards."""

    def test_a_leftover_process_is_reported_and_stopped(self):
        run, left = run_alone(['bash', '-c', 'timeout 60 sleep 61 >/dev/null 2>&1 & echo $!'], dict(os.environ))
        self.assertIn('sleep 61', left)
        with self.assertRaises(ProcessLookupError):
            os.kill(int(run.stdout), 0)


class UnusableArtifactTest(Artifact):
    name = 'sirix-cli'
    program = CLI

    def test_truncated_archive_is_blocked(self):
        archive = self.archive()
        archive.write_bytes(archive.read_bytes()[:-200])
        run = self.smoke(archive)
        self.assertEqual(1, run.returncode)
        self.assertIn('unpack: not a readable archive', run.stderr)

    def test_archive_without_an_executable_is_blocked(self):
        run = self.smoke(self.archive(executable=False))
        self.assertEqual(1, run.returncode)
        self.assertIn('no executable sirix-cli or sirix-rest-api', run.stderr)

    def test_archive_with_another_root_directory_is_blocked(self):
        run = self.smoke(self.archive(root='build'))
        self.assertEqual(1, run.returncode)

    def test_wrong_usage_is_not_a_pass(self):
        text = self.directory / 'notes.txt'
        text.write_text('no artifact')
        for artifact in ['', 'image:', 'maven:', self.directory / 'missing.tar.gz', text]:
            with self.subTest(artifact):
                self.assertEqual(2, self.smoke(artifact).returncode)
        self.assertEqual(2, self.smoke(self.archive(), SMOKE_TIMEOUT='0').returncode)


class ToolResultTest(unittest.TestCase):
    """The reader of MCP results: a failed call is a failure, never an empty text."""

    def read(self, response):
        return subprocess.run([sys.executable, '-I', str(SMOKE.with_name('mcp_text.py'))], input=response,
                              capture_output=True, text=True, check=False)

    def test_text_and_structured_results(self):
        run = self.read('{"result":{"content":[{"type":"text","text":"Update completed"}]}}')
        self.assertEqual((0, 'Update completed'), (run.returncode, run.stdout))
        run = self.read('{"result":{"content":[{"type":"text","text":"{\\"b\\":[2,1],\\"a\\":1.0}"}]}}')
        self.assertEqual((0, '{"a":1.0,"b":[2,1]}'), (run.returncode, run.stdout))

    def test_failures(self):
        for response in ['{"error":{"code":-32601}}', '{"result":{"content":[]}}', 'not json',
                         '{"result":{"isError":true,"content":[{"type":"text","text":"denied"}]}}']:
            with self.subTest(response):
                self.assertNotEqual(0, self.read(response).returncode)


if __name__ == '__main__':
    unittest.main()
