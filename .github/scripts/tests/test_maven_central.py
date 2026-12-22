"""Only the tested deployment becomes public, and only from the validated state (OPS-105)."""
import contextlib
from http.server import BaseHTTPRequestHandler, HTTPServer
import importlib.util
import io
import json
from pathlib import Path
import tempfile
import threading
import unittest


SPEC = importlib.util.spec_from_file_location('maven_central',
                                              Path(__file__).resolve().parents[1] / 'maven_central.py')
maven_central = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(maven_central)

ID = '28570f16-da32-4c14-bd2e-c1acc0782365'
OTHER = '11111111-2222-3333-4444-555555555555'
UPLOAD = 'Uploaded bundle to Central Portal as io.sirix-1.0.0, deployment id: {}\n'


class PortalCase(unittest.TestCase):
    """A portal that answers status requests from a script and records every other call."""

    def setUp(self):
        self.states = ['VALIDATED']
        self.calls = []
        case = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *arguments):
                """Keep the test output clean."""

            def respond(self):
                if self.headers['Authorization'] != 'Bearer dG9rZW4=':
                    self.answer(401, 'bad token \xe9')
                elif self.command == 'POST' and self.path == f'/status?id={ID}':
                    state = case.states.pop(0) if len(case.states) > 1 else case.states[0]
                    self.answer(200, json.dumps({'deploymentId': ID, 'deploymentState': state, 'errors': {'a': ['b']}}))
                else:
                    case.calls.append((self.command, self.path))
                    self.answer(204, '')

            do_POST = do_DELETE = respond

            def answer(self, status, text):
                self.send_response(status)
                if status != 204:
                    self.send_header('Content-Length', str(len(text)))
                self.end_headers()
                self.wfile.write(text.encode('latin-1'))

        self.server = HTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.waits = []
        self.portal = maven_central.Portal('dG9rZW4=', f'http://127.0.0.1:{self.server.server_port}', self.waits.append)

    def refused(self, action, message):
        with self.assertRaisesRegex(maven_central.PortalError, message):
            action()


class ReleaseTest(PortalCase):
    def test_a_validated_deployment_is_released_by_id(self):
        self.portal.release(ID)
        self.assertEqual([('POST', f'/deployment/{ID}')], self.calls)

    def test_no_other_state_is_released(self):
        for state in ['PENDING', 'VALIDATING', 'FAILED', 'NEW']:
            with self.subTest(state):
                self.states = [state]
                self.refused(lambda: self.portal.release(ID), f'{state}, not VALIDATED')
        self.assertEqual([], self.calls)

    def test_a_rerun_after_the_release_changes_nothing(self):
        for state in ['PUBLISHING', 'PUBLISHED']:
            self.states = [state]
            self.portal.release(ID)
        self.assertEqual([], self.calls)

    def test_a_refused_call_is_an_error(self):
        self.portal.token = 'expired'
        self.refused(lambda: self.portal.release(ID), 'HTTP 401 bad token')

    def test_an_unreachable_portal_is_an_error(self):
        portal = maven_central.Portal('dG9rZW4=', 'http://127.0.0.1:1')
        self.refused(lambda: portal.release(ID), 'status')


class DropTest(PortalCase):
    def test_validated_and_failed_deployments_are_dropped(self):
        for state in ['VALIDATED', 'FAILED']:
            self.states = [state]
            self.portal.drop(ID)
        self.assertEqual([('DELETE', f'/deployment/{ID}')] * 2, self.calls)

    def test_a_public_deployment_is_never_dropped(self):
        for state in ['PUBLISHING', 'PUBLISHED']:
            self.states = [state]
            self.refused(lambda: self.portal.drop(ID), 'cannot be dropped')
        self.assertEqual([], self.calls)


class AwaitTest(PortalCase):
    def test_waits_through_validation(self):
        self.states = ['PENDING', 'VALIDATING', 'VALIDATED']
        self.portal.await_validated(ID, attempts=3, interval=7)
        self.assertEqual([7, 7], self.waits)

    def test_a_failed_validation_reports_the_errors(self):
        self.states = ['VALIDATING', 'FAILED']
        self.refused(lambda: self.portal.await_validated(ID), r'FAILED: \{"a": \["b"\]\}')

    def test_gives_up(self):
        self.states = ['PENDING']
        self.refused(lambda: self.portal.await_validated(ID, attempts=2), 'still PENDING after 2 checks')


class DeploymentIdTest(unittest.TestCase):
    def test_reads_the_uploaded_deployment(self):
        self.assertEqual(ID, maven_central.deployment_id('> Task\n' + UPLOAD.format(ID) + 'BUILD SUCCESSFUL\n'))

    def test_none_several_or_malformed_are_refused(self):
        for log, message in [('BUILD SUCCESSFUL', 'found 0'), (UPLOAD.format(ID) + UPLOAD.format(OTHER), 'found 2'),
                             (UPLOAD.format('../x'), 'Not a deployment id')]:
            with self.subTest(log), self.assertRaisesRegex(maven_central.PortalError, message):
                maven_central.deployment_id(log)


class CommandTest(PortalCase):
    def test_each_command_does_its_own_action(self):
        api = self.portal.api
        for command, calls in [('await-validated', []), ('release', [('POST', f'/deployment/{ID}')]),
                               ('drop', [('DELETE', f'/deployment/{ID}')])]:
            with self.subTest(command), contextlib.redirect_stdout(io.StringIO()) as out:
                self.calls.clear()
                self.assertEqual(0, maven_central.main([command, ID], {'MAVEN_CENTRAL_TOKEN': 'dG9rZW4='}, api))
                self.assertEqual(f'{command}: {ID}\n', out.getvalue())
                self.assertEqual(calls, self.calls)

    def test_a_refusal_ends_with_status_1(self):
        self.states = ['FAILED']
        for command in ['await-validated', 'release']:
            with self.subTest(command), contextlib.redirect_stderr(io.StringIO()) as err:
                self.assertEqual(1, maven_central.main([command, ID], {'MAVEN_CENTRAL_TOKEN': 'dG9rZW4='},
                                                       self.portal.api))
                self.assertIn('FAILED', err.getvalue())


class CommandLineTest(unittest.TestCase):
    def run_main(self, arguments, environment=None):
        with contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(io.StringIO()) as err:
            status = maven_central.main(arguments, environment or {})
        return status, out.getvalue(), err.getvalue()

    def test_prints_the_id_of_a_log(self):
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory, 'publish.log')
            log.write_text(UPLOAD.format(ID))
            self.assertEqual((0, ID + '\n', ''), self.run_main(['deployment-id', str(log)]))
            log.write_text('')
            self.assertEqual(1, self.run_main(['deployment-id', str(log)])[0])

    def test_refuses_wrong_usage_a_missing_token_and_a_malformed_id(self):
        status, out, error = self.run_main([])
        self.assertEqual((2, ''), (status, out))
        self.assertIn('maven_central.py release ID', error)
        self.assertEqual(2, self.run_main(['publish', ID])[0])
        self.assertIn('MAVEN_CENTRAL_TOKEN is not set', self.run_main(['release', ID])[2])
        status, _, error = self.run_main(['release', '../deployments'], {'MAVEN_CENTRAL_TOKEN': 'dG9rZW4='})
        self.assertEqual(1, status)
        self.assertIn('Not a deployment id', error)


if __name__ == '__main__':
    unittest.main()
