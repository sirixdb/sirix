#!/usr/bin/env python3
"""NATIVE-508 and OPS-101: a shipped executable names no location of its build host, still logs at
run time and, on x64, is compiled for the processor's CRC32C instruction (cpu_features.py).

usage: check_executable.py [--server] EXECUTABLE

Scans the executable and every shared library the image build wrote beside it for the repository,
the user's home, the Gradle user home and the GraalVM and Java homes, then runs the executable and
compares its log output exactly: sirix-cli against a store with two corrupt headers, and with
--server the REST server through its start, one refused request and its shutdown.
"""

import argparse
import http.client
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import time
import zlib

from cpu_features import missing_cpu_features


REPOSITORY = Path(__file__).resolve().parents[2]
GZIP_MAGIC = b'\x1f\x8b\x08'
# IOStorage: two 4 KiB beacon slots follow the 4 KiB superblock.
BEACON_SLOTS = (4096, 8192)
LOG_LINE = re.compile(r'\d\d:\d\d:\d\d\.\d{3} \[main\] ERROR io\.sirix\.io\.\S+ - '
                      r'Both UberPage beacons are corrupt — unrecoverable')
SERVER_LINE = re.compile(r'\d\d:\d\d:\d\d\.\d{3} \[vert\.x-eventloop-thread-\d+\] (INFO |WARN |ERROR) '
                         r'io\.sirix\.rest\.SirixVerticle - \S.*')
# The start of a server without authentication warns about it; no route takes the path.
SERVER_EVENTS = ('AUTHENTICATION IS DISABLED (auth.mode=none)', 'Request failed: GET /no/such/route/here (statusCode=404)')
TIME_LIMIT_SECONDS = 60


def host_paths(environment):
    """Every directory of the building host that the executable could have recorded."""
    home = environment.get('HOME') or str(Path.home())
    candidates = [REPOSITORY, home, environment.get('GRADLE_USER_HOME') or Path(home, '.gradle')]
    candidates += [environment[name] for name in ('GRAALVM_HOME', 'JAVA_HOME') if environment.get(name)]
    paths = set()
    for candidate in candidates:
        for path in (Path(candidate).absolute(), Path(candidate).resolve()):
            if path == Path(path.anchor):
                raise ValueError(f'{candidate} is a file-system root and identifies no build host')
            paths.add(str(path))
    return sorted(paths)


def shipped_files(executable):
    """The executable and the shared libraries that are packed with it."""
    return [executable, *sorted(executable.parent.glob('*.so*'))]


def decompressed_members(content):
    """Gzip members, such as the embedded software bill of materials."""
    position = content.find(GZIP_MAGIC)
    while position >= 0:
        try:
            yield zlib.decompressobj(wbits=31).decompress(content[position:])
        except zlib.error:
            pass  # the three magic bytes also occur in machine code
        position = content.find(GZIP_MAGIC, position + 1)


def occurrences(content, path):
    """Printable text around each occurrence of a path, in the encodings of a Java string."""
    for encoding, width in (('utf-8', 1), ('utf-16-le', 2)):
        needle = path.encode(encoding)
        position = content.find(needle)
        while position >= 0:
            text = content[position:position + 200 * width].decode(encoding, 'replace')
            # '/srv/build' names the host, '/srv/builder' is another directory.
            if not re.match(r'[\w.-]', text[len(path):]):
                yield re.match(r'[ -~]*', text).group()
            position = content.find(needle, position + len(needle))


def check_host_paths(files, paths):
    for file in files:
        content = file.read_bytes()
        found = {text for part in (content, *decompressed_members(content))
                 for path in paths for text in occurrences(part, path)}
        for text in sorted(found):
            yield f'{file.name} contains the build-host path {text}'


def run(executable, *arguments):
    # An empty environment: the executable must not depend on the builder's.
    return subprocess.run([str(executable), *arguments], env={}, capture_output=True, text=True,
                          encoding='utf-8', timeout=TIME_LIMIT_SECONDS)


def logged_lines(result):
    """Log events and the backend's set-up notes on either stream; both start with the time."""
    return [line for stream in (result.stdout, result.stderr) for line in log_lines(stream)]


def log_lines(stream):
    return [line for line in stream.splitlines() if re.match(r'\d\d:\d\d:\d\d', line)]


def corrupt_beacons(database):
    data, = database.glob('resources/*/data/sirix.data')
    with data.open('r+b') as file:
        for offset in BEACON_SLOTS:
            file.seek(offset)
            file.write(b'\xff' * 64)


def check_logging(executable):
    """Errors reach standard error in the shipped format; warnings and set-up notes stay silent."""
    with tempfile.TemporaryDirectory() as directory:
        database = Path(directory, 'store')
        created = run(executable, '-l', str(database), 'create', 'json', '-r', 'resource', '-d', '{"key":1}')
        if created.returncode != 0:
            yield f'creating a store: status {created.returncode}, standard error {created.stderr!r}'
            return
        query = ('-l', str(database), 'query', '-r', 'resource')
        healthy = run(executable, *query)
        # Standard error may carry the Java runtime's own warnings, which are not log output.
        if healthy.returncode != 0 or healthy.stdout.strip() != '{"key":1}' or logged_lines(healthy):
            yield (f'reading a healthy store: status {healthy.returncode}, standard output '
                   f'{healthy.stdout!r}, standard error {healthy.stderr!r}')
        corrupt_beacons(database)
        corrupt = run(executable, *query)
        logged = logged_lines(corrupt)
        if len(logged) != 1 or not LOG_LINE.fullmatch(logged[0]) or logged[0] not in corrupt.stderr:
            yield f'reading a corrupt store logged {logged!r}, expected one line like {LOG_LINE.pattern}'


def free_port():
    with socket.create_server(('127.0.0.1', 0)) as probe:
        return probe.getsockname()[1]


def request_when_up(process, port, path):
    """The status of a GET as soon as the server listens, or None when it exits or never does."""
    deadline = time.monotonic() + TIME_LIMIT_SECONDS
    while process.poll() is None and time.monotonic() < deadline:
        connection = http.client.HTTPConnection('127.0.0.1', port, timeout=TIME_LIMIT_SECONDS)
        try:
            connection.request('GET', path)
            return connection.getresponse().status
        except ConnectionRefusedError:
            time.sleep(0.05)
        finally:
            connection.close()
    return None


def check_server_logging(executable):
    """The server's events reach standard error in the shipped format; standard output stays empty."""
    with tempfile.TemporaryDirectory() as directory:
        port, output, errors = free_port(), Path(directory, 'output'), Path(directory, 'errors')
        configuration = Path(directory, 'configuration.json')
        configuration.write_text(json.dumps({'use.http': True, 'auth.mode': 'none', 'port': port}))
        # The storage root lies below user.home; the empty environment is the same as for the CLI.
        command = [str(executable), f'-Duser.home={directory}', 'io.sirix.rest.SirixVerticle', '-conf', str(configuration)]
        with output.open('w') as out, errors.open('w') as err, \
                subprocess.Popen(command, env={}, cwd=directory, stdout=out, stderr=err) as process:
            try:
                status = request_when_up(process, port, '/no/such/route/here')
                process.terminate()
                process.wait(TIME_LIMIT_SECONDS)
            finally:
                process.kill()
        written, logged = output.read_text(encoding='utf-8'), errors.read_text(encoding='utf-8')
        if status != 404:
            yield f'the server answered {status} to a path no route takes, expected 404; standard error {logged!r}'
        if written:
            yield f'the server wrote to standard output: {written!r}'
        events = log_lines(logged)
        for line in events:
            if not SERVER_LINE.fullmatch(line):
                yield f'the server logged {line!r}, expected a line like {SERVER_LINE.pattern}'
        for event in SERVER_EVENTS:
            if sum(event in line for line in events) != 1:
                yield f'the server did not log {event!r} once: {events!r}'


def attempted(check, description):
    """A check that cannot finish is a failure of its own and leaves the other verdicts standing."""
    try:
        yield from check
    except Exception as error:
        yield f'{description} did not finish: {error!r}'


def main(arguments):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--server', action='store_true', help='the executable is sirix-rest-api, not sirix-cli')
    parser.add_argument('executable', type=Path)
    options = parser.parse_args(arguments)
    executable = options.executable.resolve(strict=True)
    paths = host_paths(os.environ)
    files = shipped_files(executable)
    failures = [*attempted(check_host_paths(files, paths), 'the scan for build-host paths'),
                *attempted((check_server_logging if options.server else check_logging)(executable), 'the logging check')]
    for failure in failures:
        print(f'NATIVE-508: {failure}', file=sys.stderr)
    features = [*attempted(missing_cpu_features(executable.read_bytes(), executable.name),
                           'the scan for processor features')]
    for failure in features:
        print(f'OPS-101: {failure}', file=sys.stderr)
    print(f'NATIVE-508: scanned {", ".join(file.name for file in files)} for {", ".join(paths)}: '
          f'{len(failures)} failure(s)')
    return 1 if failures or features else 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
