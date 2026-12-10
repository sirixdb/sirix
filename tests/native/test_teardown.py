"""SMOKE.md CI evidence contract; log fixtures represent emitted runtime output."""

from pathlib import Path
import subprocess
import tempfile
import unittest


CHECKER = Path(__file__).with_name('check-teardown.sh')
STDOUT = 'core_answer=42\nlibjvm_loaded=0\nteardown_begin\n'
STDERR = ('Teardown is taking too long\n'
          '  0x1234 STATUS_IN_NATIVE (ALLOW_SAFEPOINT) "sirix-snapshot-append-1"'
          ' - 0x5678 (WAITING), daemon\n')


class TeardownEvidenceTest(unittest.TestCase):
    def check(self, profile, status, stdout=STDOUT, stderr=STDERR):
        with tempfile.TemporaryDirectory() as directory:
            run = Path(directory)
            (run / 'stdout.log').write_text(stdout)
            (run / 'stderr.log').write_text(stderr)
            return subprocess.run(['bash', str(CHECKER), profile, str(status), directory],
                                  capture_output=True, text=True).returncode

    def test_snapshot_laggard_killed_by_watchdog_or_runtime_abort(self):
        for profile in ('core', 'query'):
            stdout = STDOUT + ('query_answer=42\n' if profile == 'query' else '')
            for status in (134, 137):
                with self.subTest(profile=profile, status=status):
                    self.assertEqual(0, self.check(profile, status, stdout))

    def test_other_exits_do_not_prove_the_shutdown_omission(self):
        for status in (0, 1, 92, 124, 139):
            with self.subTest(status=status):
                self.assertNotEqual(0, self.check('core', status))

    def test_signal_without_each_required_observation_is_rejected(self):
        for status in (134, 137):
            for missing in ('core_answer=42\n', 'teardown_begin\n'):
                with self.subTest(status=status, missing=missing):
                    self.assertNotEqual(0, self.check('core', status, STDOUT.replace(missing, '')))
            for stderr in ('', 'Teardown is taking too long\n',
                           STDERR.replace('sirix-snapshot-append-1', 'unrelated-worker'),
                           STDERR.replace('Teardown is taking too long\n', ''),
                           'THREAD sirix-snapshot-append-1 daemon=true state=WAITING\n'):
                with self.subTest(status=status, stderr=stderr):
                    self.assertNotEqual(0, self.check('core', status, stderr=stderr))

    def test_query_must_complete_before_teardown_failure(self):
        for status in (134, 137):
            for query in ('', 'query_answer=-1\n'):
                with self.subTest(status=status, query=query):
                    self.assertNotEqual(0, self.check('query', status, STDOUT + query))
