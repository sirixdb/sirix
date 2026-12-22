"""NATIVE-508: contract of the shipped-executable check; fixtures imitate a binary and the CLI."""

import contextlib
import gzip
import io
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).parent))
import check_executable  # noqa: E402

CORRUPT = 'Both UberPage beacons are corrupt — unrecoverable'
EVENT = f'10:11:12.345 [main] ERROR io.sirix.io.filechannel.FileChannelReader - {CORRUPT}'

CREATE = "data.parent.mkdir(parents=True); data.write_bytes(bytes(16384))"

# A stand-in for sirix-cli: 'create' writes a store file, 'query' reads its two header slots.
FAKE_CLI = """#!{python}
import os, pathlib, sys
location, command, arguments = pathlib.Path(sys.argv[2]), sys.argv[3], sys.argv[4:]
data = location / 'resources' / 'resource' / 'data' / 'sirix.data'
if 'HOME' in os.environ:
    sys.exit('the environment of the builder is visible')
if sys.argv[1] != '-l' or location.name.startswith('-'):
    sys.exit('usage: -l LOCATION COMMAND')
if [command, *arguments] == ['create', 'json', '-r', 'resource', '-d', '{{"key":1}}']:
    if {create_status}:
        sys.exit({create_status})
    {create}
    sys.exit()
if [command, *arguments] != ['query', '-r', 'resource']:
    sys.exit('unknown command')
print('WARNING: a note of the Java runtime', file=sys.stderr)
content = data.read_bytes()
if content[4096] and content[8192]:
    {corrupt}
    sys.exit(1)
{healthy}
"""


class HostPathsTest(unittest.TestCase):
    def test_every_location_of_the_build_host_is_searched(self):
        paths = check_executable.host_paths(
            {'HOME': '/srv/user', 'GRADLE_USER_HOME': '/srv/cache', 'GRAALVM_HOME': '/srv/graal',
             'JAVA_HOME': '/srv/java'})
        self.assertEqual({'/srv/user', '/srv/cache', '/srv/graal', '/srv/java',
                          str(check_executable.REPOSITORY)}, set(paths))

    def test_the_repository_is_the_checkout_that_holds_the_specification(self):
        self.assertTrue((check_executable.REPOSITORY / 'spec').is_dir())

    def test_the_users_home_is_known_without_its_variable(self):
        with mock.patch.object(Path, 'home', return_value=Path('/srv/account')):
            self.assertIn('/srv/account', check_executable.host_paths({}))

    def test_the_gradle_home_defaults_to_the_users_home(self):
        self.assertIn('/srv/user/.gradle', check_executable.host_paths({'HOME': '/srv/user'}))

    def test_a_linked_location_is_searched_under_both_names(self):
        with tempfile.TemporaryDirectory() as directory:
            real, link = Path(directory).resolve() / 'real', Path(directory).resolve() / 'link'
            real.mkdir()
            link.symlink_to(real)
            paths = check_executable.host_paths({'HOME': str(link)})
        self.assertIn(str(real), paths)
        self.assertIn(str(link), paths)

    def test_a_file_system_root_is_refused(self):
        with self.assertRaisesRegex(ValueError, 'identifies no build host'):
            check_executable.host_paths({'HOME': '/'})


class HostPathScanTest(unittest.TestCase):
    def scan(self, content, paths=('/srv/build',)):
        with tempfile.TemporaryDirectory() as directory:
            file = Path(directory, 'sirix-cli')
            file.write_bytes(content)
            return list(check_executable.check_host_paths([file], paths))

    def test_a_path_is_reported_with_its_file_and_text(self):
        self.assertEqual(['sirix-cli contains the build-host path /srv/build/core.jar!/logback.xml'],
                         self.scan(b'\0\x01file:/srv/build/core.jar!/logback.xml\0\0'))

    def test_the_directory_itself_is_reported(self):
        for end in (b'', b'\0', b'"', b':'):
            with self.subTest(end=end):
                self.assertEqual(1, len(self.scan(b'\0/srv/build' + end)))

    def test_each_distinct_text_is_reported_once(self):
        self.assertEqual(2, len(self.scan(b'/srv/build/a\0/srv/build/b\0/srv/build/a\0')))

    def test_overlapping_locations_report_a_text_once(self):
        self.assertEqual(1, len(self.scan(b'/srv/build/a\0', ('/srv/build', '/srv/build/a'))))

    def test_a_wide_java_string_is_reported(self):
        self.assertEqual(['sirix-cli contains the build-host path /srv/build/a'],
                         self.scan(b'\0\0' + '/srv/build/a'.encode('utf-16-le') + b'\0\0'))

    def test_a_long_text_is_cut_at_200_characters_in_both_encodings(self):
        text = '/srv/build/' + 'a' * 300
        for encoding in ('utf-8', 'utf-16-le'):
            with self.subTest(encoding):
                self.assertEqual(['sirix-cli contains the build-host path ' + text[:200]],
                                 self.scan(text.encode(encoding)))

    def test_binary_data_may_follow_a_path(self):
        self.assertEqual(['sirix-cli contains the build-host path /srv/build/a'],
                         self.scan(b'/srv/build/a\xff\xfe'))

    def test_a_compressed_path_is_reported(self):
        member = gzip.compress(b'x' * 100 + b'\0/srv/build/a\0' + b'x' * 100)
        self.assertNotIn(b'/srv/build', member)
        self.assertEqual(['sirix-cli contains the build-host path /srv/build/a'],
                         self.scan(b'\x1f\x8b\x08 is not a member' + member + b'\0trailing'))

    def test_other_content_passes(self):
        for content in (b'', b'/srv/builder/a', b'/srv/build-tools', b'/srv/build.d', b'/srv/other',
                        b'\x1f\x8b\x08 is not a gzip member'):
            with self.subTest(content=content):
                self.assertEqual([], self.scan(content))

    def test_libraries_beside_the_executable_are_shipped_with_it(self):
        with tempfile.TemporaryDirectory() as directory:
            names = ('sirix-cli', 'libnet.so', 'libawt.so.1', 'sirix-cli.build_artifacts.txt')
            for name in names:
                Path(directory, name).touch()
            self.assertEqual(['sirix-cli', 'libawt.so.1', 'libnet.so'],
                             [file.name for file in check_executable.shipped_files(Path(directory, 'sirix-cli'))])


class LoggingTest(unittest.TestCase):
    HEALTHY = """print('{"key":1}')"""

    def check(self, **fixture):
        with tempfile.TemporaryDirectory() as directory:
            return list(check_executable.check_logging(self.executable(directory, **fixture)))

    @staticmethod
    def executable(directory, corrupt=f'print({EVENT!r}, file=sys.stderr)', healthy=HEALTHY,
                   create_status=0, create=CREATE):
        file = Path(directory, 'sirix-cli')
        file.write_text(FAKE_CLI.format(python=sys.executable, corrupt=corrupt, healthy=healthy,
                                        create_status=create_status, create=create), encoding='utf-8')
        file.chmod(0o755)
        return file

    def test_the_error_in_the_shipped_format_passes(self):
        self.assertEqual([], self.check())

    def test_a_stack_trace_around_the_event_is_not_an_event(self):
        self.assertEqual([], self.check(
            corrupt=f'print({EVENT!r} + "\\nException in thread main\\n\\tat io.sirix.Main", file=sys.stderr)'))

    def test_a_missing_misplaced_or_changed_event_fails(self):
        warning = EVENT.replace('ERROR', 'WARN ').replace('Both', 'Primary')
        for name, corrupt in (
                ('nothing logged', 'pass'),
                ('on standard output', f'print({EVENT!r})'),
                ('another format', f'print({EVENT.replace("[main] ", "")!r}, file=sys.stderr)'),
                ('another level', f'print({EVENT.replace("ERROR", "INFO")!r}, file=sys.stderr)'),
                ('text after the message', f'print({EVENT + "!"!r}, file=sys.stderr)'),
                ('a warning as well', f'print({warning!r} + chr(10) + {EVENT!r}, file=sys.stderr)'),
                ('set-up notes', f'print("10:11:12,345 |-INFO in ch.qos.logback"); print({EVENT!r}, file=sys.stderr)')):
            with self.subTest(name):
                self.assertEqual(1, len(self.check(corrupt=corrupt)))

    def test_a_healthy_store_must_answer_without_log_output(self):
        for name, healthy in (
                ('no answer', 'pass'),
                ('failure', self.HEALTHY + '; sys.exit(3)'),
                ('set-up notes', 'print("10:11:12,345 |-WARN in ch.qos.logback"); ' + self.HEALTHY),
                ('an event', f'print({EVENT!r}, file=sys.stderr); ' + self.HEALTHY)):
            with self.subTest(name):
                failure, = self.check(healthy=healthy)
                self.assertIn('healthy store', failure)

    def test_a_store_that_cannot_be_created_fails(self):
        failure, = self.check(create_status=4)
        self.assertIn('creating a store: status 4', failure)

    def test_a_probe_that_cannot_finish_raises_out_of_the_check(self):
        with self.assertRaises(ValueError):
            self.check(create='pass')


class CommandTest(unittest.TestCase):
    def run_check(self, content_after='', **fixture):
        with tempfile.TemporaryDirectory() as directory:
            file = LoggingTest.executable(directory, **fixture)
            with file.open('a', encoding='utf-8') as script:
                script.write(content_after)
            output, errors = io.StringIO(), io.StringIO()
            with mock.patch.dict('os.environ', {'HOME': '/srv/user'}, clear=True), \
                    contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
                status = check_executable.main([str(file)])
        return status, output.getvalue(), errors.getvalue()

    def test_a_clean_executable_succeeds_and_names_what_was_searched(self):
        status, output, errors = self.run_check()
        self.assertEqual((0, ''), (status, errors))
        self.assertIn('scanned sirix-cli for', output)
        self.assertIn('/srv/user', output)

    def test_a_home_path_fails(self):
        status, _, errors = self.run_check('# /srv/user/x\n')
        self.assertEqual(1, status)
        self.assertEqual('NATIVE-508: sirix-cli contains the build-host path /srv/user/x\n', errors)

    def test_a_host_path_is_reported_although_the_logging_check_cannot_finish(self):
        status, output, errors = self.run_check('# /srv/user/x\n', create='pass')
        self.assertEqual(1, status)
        self.assertIn('NATIVE-508: sirix-cli contains the build-host path /srv/user/x\n', errors)
        self.assertIn('NATIVE-508: the logging check did not finish: ValueError(', errors)
        self.assertIn('3 failure(s)', output)

    def test_run_as_a_script_its_exit_status_is_the_verdict(self):
        for corrupt, status in (('pass', 1), (f'print({EVENT!r}, file=sys.stderr)', 0)):
            with self.subTest(status), tempfile.TemporaryDirectory() as directory:
                result = subprocess.run(
                    [sys.executable, check_executable.__file__, str(LoggingTest.executable(directory, corrupt))],
                    env={'HOME': '/srv/user'}, capture_output=True, text=True, check=False)
                self.assertEqual(status, result.returncode)
                self.assertEqual(bool(status), 'reading a corrupt store logged' in result.stderr)

    def test_a_missing_executable_is_an_error(self):
        with self.assertRaises(FileNotFoundError):
            check_executable.main(['/srv/absent/sirix-cli'])


if __name__ == '__main__':
    unittest.main()
