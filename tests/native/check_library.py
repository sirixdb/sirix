#!/usr/bin/env python3
"""NativeLibraryArtifact: checks of the libsirix build artifact (NATIVE-502 to NATIVE-507).

Requirements: spec/NATIVE-embedded-c-api.md, section 2.5. Check specification: LIBRARY.md.

    check_library.py pin                 print the single GraalVM pin of the workflows
    check_library.py manifest ...        write libsirix-manifest.json from the built binary
    check_library.py verify ...          check the binary, its manifest and its build inputs

Exit status: 0 every check of every requirement passed, 1 a requirement is violated and each
violation is printed as `FAIL NATIVE-...`, 2 the check could not run. No input ends the run in a
traceback: a malformed manifest is a NATIVE-506 violation, anything else that cannot be read or
understood, including an unexpected internal error, exits 2 with a reason of one line, or of one
line followed by the failing tool's own diagnostics.
"""

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

from check_executable import decompressed_members, occurrences
from cpu_features import missing_cpu_features

PREVIEW_SONAME = 'libsirix.so.0'
PREVIEW_ABI_VERSION = 1  # major 0, minor 1
PREVIEW_CAPABILITIES = 0
CPU_TARGET = 'x86-64-v3'
# What the library needs beyond the target: the processor's CRC32C instruction (NATIVE-503).
CPU_FEATURES = ['CLMUL']
NOP_PROVIDER = 'org.slf4j.nop.NOPServiceProvider'
PROVIDER_SERVICE = 'META-INF/services/org.slf4j.spi.SLF4JServiceProvider'
# NATIVE-502: the image holds core, query and their third-party dependencies only. The example
# module is named sirix-example and lives in the directory sirix-examples.
FORBIDDEN_MODULES = ('sirix-rest-api', 'sirix-kotlin-cli', 'sirix-kotlin-api', 'sirix-mcp',
                     'sirix-benchmarks', 'sirix-example', 'sirix-examples')
MANIFEST_KEYS = {
    'schema': None,
    'artifact': {'file', 'bytes', 'sha256', 'soname', 'needed', 'exports', 'glibc',
                 'abiVersion', 'capabilities'},
    'toolchain': {'graalvm', 'java', 'cCompiler', 'cpuTarget', 'optimization',
                  'garbageCollector'},
    'image': {'codeAreaBytes', 'imageHeapBytes', 'totalBytes'},
    'build': {'wallSeconds', 'peakRssBytes'},
    'dependencies': None,
}
DEPENDENCY_KEYS = {'name', 'coordinates', 'sha256', 'snapshot'}
PROBE_LINES = ('core_answer=42', 'query_answer=42', 'libjvm_loaded=0', 'snapshot_shutdown=0',
               'teardown_result=0')
ROOT = Path(__file__).resolve().parents[2]
CLIENT_SOURCE = ROOT / 'tests/native/library_client.c'
SMOKE_SOURCE = ROOT / 'tests/native/smoke.c'
HEADER_DIRECTORY = ROOT / 'include'
# NATIVE-504/507: names the published binary must not resolve, of the builder and of the probe.
ABSENT_SYMBOLS = ('graal_create_isolate', 'graal_attach_thread', 'graal_tear_down_isolate',
                  'JNI_CreateJavaVM', 'smoke_core', 'smoke_query', 'smoke_shutdown',
                  'smoke_threads', 'sbom')


class CheckError(Exception):
    """The check itself could not run; never a verdict about the artifact."""


class Findings:
    """Violations by requirement; a check appends and keeps going."""

    def __init__(self):
        self.failures = []
        self.passed = []

    def check(self, requirement, name, problems):
        problems = list(problems)
        if problems:
            self.failures.extend((requirement, name, problem) for problem in problems)
        else:
            self.passed.append((requirement, name))


def run(argv, **options):
    environment = dict(os.environ, LC_ALL='C')
    try:
        return subprocess.run([str(argument) for argument in argv], capture_output=True,
                              text=True, env=options.pop('env', environment), **options)
    except FileNotFoundError as missing:
        raise CheckError(f'missing tool: {missing.filename}') from missing


def tool_output(argv):
    result = run(argv)
    if result.returncode != 0:
        raise CheckError(f'{" ".join(str(a) for a in argv)} failed: {result.stderr.strip()}')
    return result.stdout


def sha256_of(path):
    """SHA-256 of a file, or of a directory's sorted (relative path, file digest) records."""
    path = Path(path)
    digest = hashlib.sha256()
    if path.is_dir():
        for member in sorted(p for p in path.rglob('*') if p.is_file()):
            digest.update(member.relative_to(path).as_posix().encode())
            digest.update(b'\0')
            digest.update(bytes.fromhex(sha256_of(member)))
        return digest.hexdigest()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1 << 20), b''):
            digest.update(block)
    return digest.hexdigest()


def read_text(path):
    """The text of an input file; unreadable or not UTF-8 is a tooling error naming the file."""
    try:
        return Path(path).read_text()
    except (OSError, ValueError) as failure:
        raise CheckError(f'cannot read {path}: {failure}') from failure


def read_list(path):
    """A reviewed inventory: one entry per line; blank lines and # comments are ignored."""
    entries = []
    for line in read_text(path).splitlines():
        line = line.split('#', 1)[0].strip()
        if line:
            entries.append(line)
    if len(set(entries)) != len(entries):
        raise CheckError(f'duplicate entry in {path}')
    return entries


# --- ELF facts -----------------------------------------------------------------------------------

def dynamic_section(library):
    """SONAME, NEEDED and the hardening-relevant tags of the dynamic section."""
    facts = {'soname': None, 'needed': [], 'rpath': [], 'runpath': [], 'textrel': False}
    lists = {'NEEDED': 'needed', 'RPATH': 'rpath', 'RUNPATH': 'runpath'}
    for line in tool_output(['readelf', '-dW', library]).splitlines():
        match = re.match(r'\s*0x[0-9a-f]+\s+\((\w+)\)\s*(.*)$', line)
        if not match:
            continue
        tag, value = match.groups()
        name = re.search(r'\[(.*)\]', value)
        if tag in lists:
            facts[lists[tag]].append(name.group(1))
        elif tag == 'SONAME':
            facts['soname'] = name.group(1)
        elif tag == 'TEXTREL' or (tag == 'FLAGS' and 'TEXTREL' in value):
            facts['textrel'] = True
    return facts


def executable_stack(library):
    """True unless a GNU_STACK header exists and is not executable."""
    for line in tool_output(['readelf', '-lW', library]).splitlines():
        fields = line.split()
        if fields and fields[0] == 'GNU_STACK':
            return 'E' in fields[-2]
    return True


SYMBOL_TABLE_HEADER = re.compile(r"\s*Symbol table '.*' contains \d+ entries:\s*$")
SYMBOL_COLUMNS = re.compile(r'\s*Num:\s+Value\s+Size\s+Type\s+Bind\s+Vis\s+Ndx\s+Name\s*$')
SYMBOL_ROW = re.compile(r'\s*(\d+):\s+[0-9a-f]+\s+(?:0x)?[0-9a-f]+\s+(\w+)\s+(\w+)\s+(\w+)\s+(\S+)'
                        r'(?:\s+(\S+))?(?:\s+\(\d+\))?\s*$', re.IGNORECASE)


def dynamic_symbols(library):
    """(defined, undefined) records of .dynsym: name, version, type, bind and visibility.

    readelf prints the size column in decimal up to 99,999 and in hexadecimal above it. Only the
    table's header lines and the unnamed entry 0 are passed over; any other row the parser cannot
    read is a tooling error, never a silently dropped symbol.
    """
    defined, undefined = [], []
    for line in tool_output(['readelf', '--dyn-syms', '-W', library]).splitlines():
        if not line.strip() or SYMBOL_TABLE_HEADER.match(line) or SYMBOL_COLUMNS.match(line):
            continue
        match = SYMBOL_ROW.match(line)
        if not match:
            raise CheckError(f'unreadable .dynsym row of {Path(library).name}: {line.strip()!r}')
        number, kind, bind, visibility, index, symbol = match.groups()
        if symbol is None:
            if number != '0':
                raise CheckError(f'unnamed .dynsym entry {number} of {Path(library).name}')
            continue
        name, _, version = symbol.partition('@')
        record = {'name': name, 'version': version.lstrip('@'), 'type': kind, 'bind': bind,
                  'visibility': visibility}
        if index == 'UND':
            undefined.append(record)
        else:
            defined.append(record)
    return defined, undefined


def newest_glibc(undefined):
    """The newest GLIBC_x.y version among the imported symbols, as 'x.y'; None without one."""
    versions = set()
    for record in undefined:
        match = re.fullmatch(r'GLIBC_(\d+(?:\.\d+)*)', record['version'])
        if match:
            versions.add(tuple(int(part) for part in match.group(1).split('.')))
    return '.'.join(str(part) for part in max(versions)) if versions else None


IDENTITY_PROBE = '''
import ctypes, os, sys
loaded = ctypes.CDLL(sys.argv[1], mode=os.RTLD_NOW | os.RTLD_LOCAL)
loaded.sirix_abi_version.restype = ctypes.c_uint32
loaded.sirix_abi_version.argtypes = []
loaded.sirix_capabilities.restype = ctypes.c_uint64
loaded.sirix_capabilities.argtypes = []
print(loaded.sirix_abi_version(), loaded.sirix_capabilities())
'''


def reported_identity(library):
    """(abi version, capability mask) as the loaded binary reports them (NATIVE-405).

    Python loads the binary directly, in a child process: the checker never runs the code of
    the file it judges in its own process.
    """
    result = run([sys.executable, '-c', IDENTITY_PROBE, Path(library).resolve()])
    values = result.stdout.split()
    if result.returncode != 0 or len(values) != 2:
        # A binary that cannot be loaded or lacks the identity functions reports no identity.
        return None, None
    return int(values[0]), int(values[1])


def artifact_facts(library):
    """Everything the manifest states about the binary, derived from the file (NATIVE-506)."""
    library = Path(library)
    dynamic = dynamic_section(library)
    defined, undefined = dynamic_symbols(library)
    abi_version, capabilities = reported_identity(library)
    return {
        'file': library.name,
        'bytes': library.stat().st_size,
        'sha256': sha256_of(library),
        'soname': dynamic['soname'],
        'needed': dynamic['needed'],
        'exports': sorted(record['name'] for record in defined),
        'glibc': newest_glibc(undefined),
        'abiVersion': abi_version,
        'capabilities': capabilities,
    }


# --- NATIVE-503: toolchain and dependencies ------------------------------------------------------

def step_version(lines, number):
    """The `version:` input of the workflow step whose `uses:` is on line `number`; None if absent."""
    line = lines[number]
    step_indent = len(line) - len(line.lstrip(' -'))
    for following in lines[number + 1:]:
        if following.strip() and len(following) - len(following.lstrip(' ')) < step_indent:
            return None
        match = re.match(r'\s*version:\s*(.+?)\s*(?:#.*)?$', following)
        if match:
            return match.group(1).strip('\'"')
    return None


def toolchain_pin(workflows):
    """The one GraalVM version every setup-graalvm step names, or CheckError."""
    literals = {}
    for workflow in sorted(Path(workflows).glob('*.y*ml')):
        lines = read_text(workflow).splitlines()
        for number, line in enumerate(lines):
            if not re.search(r'\buses:\s*graalvm/setup-graalvm@', line):
                continue
            version = step_version(lines, number)
            where = f'{workflow.name}:{number + 1}'
            if version is None:
                raise CheckError(f'{where}: setup-graalvm step names no version')
            # A step may read the pin instead of repeating it; only literals define it.
            if not version.startswith('${{'):
                literals[where] = version
    if not literals:
        raise CheckError(f'no setup-graalvm step in {workflows} names a literal version')
    if len(set(literals.values())) != 1:
        raise CheckError('the workflows pin different GraalVM versions: '
                         + ', '.join(f'{where} {version}' for where, version in literals.items()))
    return next(iter(literals.values()))


def check_toolchain(toolchain, pin, properties):
    """NATIVE-503: the pinned builder, the explicit portable CPU target and the features beside it."""
    builder = str(toolchain.get('graalvm'))
    if not re.search(r'(?<![0-9.])' + re.escape(pin) + r'(?![0-9.])', builder):
        yield f'built by {builder!r}, the pinned GraalVM is {pin}'
    if toolchain.get('cpuTarget') != CPU_TARGET:
        yield f'CPU target is {toolchain.get("cpuTarget")!r}, required {CPU_TARGET}'
    arguments = native_image_arguments(properties)
    declared = re.findall(r'(?<!\S)-march=(\S+)', arguments)
    if declared != [CPU_TARGET]:
        yield f'{Path(properties).name} declares CPU targets {declared}, required [{CPU_TARGET!r}]'
    features = re.findall(r'(?<!\S)-H:CPUFeatures=(\S+)', arguments)
    if features != CPU_FEATURES:
        yield f'{Path(properties).name} declares CPU features {features}, required {CPU_FEATURES}'


def native_image_arguments(properties):
    """The Args value of a native-image.properties file, continuation lines joined."""
    text = re.sub(r'\\\n', ' ', read_text(properties))
    arguments = [line.split('=', 1)[1] for line in text.splitlines()
                 if re.match(r'\s*Args\s*=', line)]
    return ' '.join(arguments)


def dependency_records(dependencies):
    """Manifest records of the classpath artifacts, in classpath order."""
    records = []
    for entry in dependencies:
        coordinates = entry.get('coordinates')
        records.append({
            'name': Path(entry['path']).name,
            'coordinates': coordinates,
            'sha256': sha256_of(entry['path']),
            'snapshot': bool(coordinates) and coordinates.endswith('-SNAPSHOT'),
        })
    return records


def check_dependencies(manifest_records, dependencies):
    """NATIVE-503: every classpath artifact is recorded with its current hash."""
    expected = dependency_records(dependencies)
    if len(manifest_records) != len(expected):
        yield (f'the manifest records {len(manifest_records)} dependencies, the classpath holds '
               f'{len(expected)}')
        return
    for record, current in zip(manifest_records, expected):
        if record != current:
            yield f'dependency record of {current["name"]} differs from the classpath artifact'


# --- NATIVE-502: build inputs --------------------------------------------------------------------

def entry_members(entry):
    """Member paths of a classpath entry: a directory tree or a jar."""
    entry = Path(entry)
    if entry.is_dir():
        return [member.relative_to(entry).as_posix() for member in entry.rglob('*')
                if member.is_file()]
    if entry.is_file():
        try:
            with zipfile.ZipFile(entry) as archive:
                return [name for name in archive.namelist() if not name.endswith('/')]
        except zipfile.BadZipFile as failure:
            raise CheckError(f'classpath entry is not a jar: {entry}') from failure
    raise CheckError(f'classpath entry does not exist: {entry}')


def read_member(entry, member):
    entry = Path(entry)
    if entry.is_dir():
        return (entry / member).read_text()
    with zipfile.ZipFile(entry) as archive:
        return archive.read(member).decode()


def metadata_directories(classpath):
    """The reachability-metadata directories the image consumes, relative to META-INF/native-image.

    A directory is named by its first two components, <group>/<artifact>. A jar that keeps its
    files in a shallower directory is named by that directory. Files in META-INF/native-image
    itself, which native-image reads as well, are named `.:<artifact>` after the classpath entry
    (its file name up to the version), so that a second such jar cannot hide behind the first.
    """
    found = set()
    for entry in classpath:
        artifact = re.sub(r'-\d.*$', '', Path(entry).stem)
        for member in entry_members(entry):
            parts = member.split('/')
            if parts[:2] == ['META-INF', 'native-image'] and len(parts) > 2:
                found.add('/'.join(parts[2:-1][:2]) or f'.:{artifact}')
    return sorted(found)


def entry_problems(entry):
    """NATIVE-502: one classpath entry is no foreign module and registers no logging backend."""
    name = Path(entry).name
    for module in FORBIDDEN_MODULES:
        if module in Path(entry).as_posix().split('/') or name.startswith(module + '-'):
            yield f'classpath contains the {module} module: {name}'
    if PROVIDER_SERVICE in entry_members(entry):
        for line in read_member(entry, PROVIDER_SERVICE).splitlines():
            provider = line.split('#', 1)[0].strip()
            if provider and provider != NOP_PROVIDER:
                yield f'classpath contains the logging backend {provider}: {name}'


def check_inputs(classpath, inventory):
    """NATIVE-502: no foreign module, no logging backend, the reviewed metadata inventory."""
    for entry in classpath:
        yield from entry_problems(entry)
    consumed = set(metadata_directories(classpath))
    for directory in sorted(consumed - set(inventory)):
        yield f'image consumes unreviewed reachability metadata: {directory}'
    for directory in sorted(set(inventory) - consumed):
        yield f'reviewed reachability metadata is not on the classpath: {directory}'


# --- NATIVE-504: exports and identity ------------------------------------------------------------

def check_exports(library, inventory):
    """NATIVE-504: the dynamic symbol table defines the inventory's functions and nothing else."""
    defined, _ = dynamic_symbols(library)
    names = [record['name'] for record in defined]
    for name in sorted(set(inventory) - set(names)):
        yield f'missing export: {name}'
    for name in sorted(set(names) - set(inventory)):
        yield f'unexpected export: {name}'
    for record in defined:
        if record['name'] in inventory and (record['type'], record['bind'],
                                            record['visibility']) != ('FUNC', 'GLOBAL', 'DEFAULT'):
            yield (f'{record["name"]} is {record["type"]}/{record["bind"]}/'
                   f'{record["visibility"]}, required FUNC/GLOBAL/DEFAULT')


def check_identity(facts):
    """NATIVE-504: a preview carries the preview SONAME, ABI 0.1 and no capability."""
    if facts['soname'] != PREVIEW_SONAME:
        yield f'SONAME is {facts["soname"]!r}, a preview carries {PREVIEW_SONAME}'
    if facts['abiVersion'] is None:
        yield 'the binary cannot be loaded or lacks the identity functions'
    elif facts['abiVersion'] != PREVIEW_ABI_VERSION:
        yield (f'sirix_abi_version reports {facts["abiVersion"]:#010x}, a preview reports '
               f'{PREVIEW_ABI_VERSION:#010x}')
    elif facts['capabilities'] != PREVIEW_CAPABILITIES:
        yield f'sirix_capabilities reports {facts["capabilities"]}, a preview reports 0'


# --- NATIVE-505: self-contained binary -----------------------------------------------------------

def host_prefixes(paths):
    """Absolute host locations, as given and resolved; too short a prefix is refused."""
    prefixes = []
    for path in paths:
        if not os.path.isabs(path):
            raise CheckError(f'host path is not absolute: {path}')
        for form in (os.path.normpath(path), str(Path(path).resolve())):
            if len(Path(form).parts) < 3:
                raise CheckError(f'host path is too short to identify this host: {path}')
            if form not in prefixes:
                prefixes.append(form)
    if not prefixes:
        raise CheckError('no host path to check')
    return prefixes


def check_host_paths(files, prefixes):
    """NATIVE-505: no location of the building host occurs in the published files.

    A location counts as UTF-8 and as UTF-16-LE text, in the file's own bytes and in every gzip
    member it embeds, such as the software bill of materials. Every distinct occurrence is
    reported; nested prefixes (a home and a directory below it) find the same text once.
    """
    for path in files:
        content = Path(path).read_bytes()
        found = {text for part in (content, *decompressed_members(content))
                 for prefix in prefixes for text in occurrences(part, prefix)}
        for text in sorted(found):
            yield f'{Path(path).name} contains the host path {text}'


def check_dynamic(library, needed):
    """NATIVE-505: reviewed dependencies only, no JDK library, no run path or text relocation."""
    dynamic = dynamic_section(library)
    for name in sorted(set(dynamic['needed']) - set(needed)):
        yield f'unreviewed dependency: {name}'
    for name in sorted(set(needed) - set(dynamic['needed'])):
        yield f'reviewed dependency is not needed: {name}'
    for name in dynamic['needed']:
        if re.match(r'lib(jvm|java|jli|awt|nio|net|zip|management)\b', name):
            yield f'depends on a JDK library: {name}'
    for tag in ('rpath', 'runpath'):
        if dynamic[tag]:
            yield f'carries DT_{tag.upper()} {dynamic[tag]}'
    if dynamic['textrel']:
        yield 'carries text relocations'
    if executable_stack(library):
        yield 'requests an executable stack'


# --- NATIVE-506: manifest ------------------------------------------------------------------------

def build_facts(build_output):
    """Toolchain, image and builder sections from GraalVM's build-output JSON."""
    try:
        general = build_output['general_info']
        compiler = general['graal_compiler']
        details = build_output['image_details']
        usage = build_output['resource_usage']
        return {
            'toolchain': {
                'graalvm': general['graalvm_version'],
                'java': general['java_version'],
                'cCompiler': general['c_compiler'],
                'cpuTarget': compiler['march'],
                'optimization': compiler['optimization_level'],
                'garbageCollector': general['garbage_collector'],
            },
            'image': {
                'codeAreaBytes': details['code_area']['bytes'],
                'imageHeapBytes': details['image_heap']['bytes'],
                'totalBytes': details['total_bytes'],
            },
            'build': {
                'wallSeconds': usage['total_secs'],
                'peakRssBytes': usage['memory']['peak_rss_bytes'],
            },
        }
    except (KeyError, TypeError) as failure:
        raise CheckError(f'build output lacks {failure}') from failure


def write_manifest(library, build_output, dependencies, destination):
    """NATIVE-506: the manifest of a built binary; every artifact hashed, a SNAPSHOT marked."""
    records = dependency_records(dependencies)
    manifest = {'schema': 1, 'artifact': artifact_facts(library)}
    if manifest['artifact']['abiVersion'] is None:
        raise CheckError(f'{library} cannot be loaded or lacks the identity functions')
    manifest.update(build_facts(build_output))
    manifest['dependencies'] = records
    Path(destination).write_text(json.dumps(manifest, indent=2) + '\n')
    return manifest


def shape_problems(manifest):
    """Schema 1: exactly the known sections, each with exactly its fields."""
    if not isinstance(manifest, dict) or set(manifest) != set(MANIFEST_KEYS):
        yield f'manifest sections are {sorted(manifest) if isinstance(manifest, dict) else manifest}'
        return
    if manifest['schema'] != 1 or isinstance(manifest['schema'], bool):
        yield f'manifest schema is {manifest["schema"]!r}, required 1'
    if not isinstance(manifest['dependencies'], list):
        yield f'manifest section dependencies is {manifest["dependencies"]!r}, required a list'
    for section, keys in MANIFEST_KEYS.items():
        if keys is not None and (not isinstance(manifest[section], dict)
                                 or set(manifest[section]) != keys):
            yield f'manifest section {section} does not hold exactly {sorted(keys)}'


def record_problems(records):
    """Every dependency record is complete, hashed and states its SNAPSHOT status truthfully."""
    if not isinstance(records, list) or not records:
        yield 'manifest lists no dependency'
        return
    for record in records:
        if not isinstance(record, dict) or set(record) != DEPENDENCY_KEYS:
            yield f'malformed dependency record: {record!r}'
        elif not re.fullmatch(r'[0-9a-f]{64}', str(record['sha256'])):
            yield f'dependency record of {record["name"]} has no SHA-256'
        elif record['snapshot'] is not (isinstance(record['coordinates'], str)
                                        and record['coordinates'].endswith('-SNAPSHOT')):
            yield f'dependency record of {record["name"]} misstates its SNAPSHOT status'


def measure_problems(manifest):
    """Builder time and memory are positive numbers; image sizes are positive integers."""
    for key in ('wallSeconds', 'peakRssBytes'):
        value = manifest['build'][key]
        if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0:
            yield f'manifest build.{key} is {value!r}, required a positive number'
    for key in sorted(MANIFEST_KEYS['image']):
        value = manifest['image'][key]
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            yield f'manifest image.{key} is {value!r}, required a positive integer'


def check_manifest(manifest, library):
    """NATIVE-506: schema 1, every section complete, binary facts equal to the file's."""
    malformed = list(shape_problems(manifest))
    if malformed:
        yield from malformed
        return
    yield from record_problems(manifest['dependencies'])
    for key, value in artifact_facts(library).items():
        stated = manifest['artifact'][key]
        if stated != value or type(stated) is not type(value):
            yield f'manifest states {key} {stated!r}, the file has {value!r}'
    yield from measure_problems(manifest)


# --- NATIVE-504 / NATIVE-507: loader client and engine probe -------------------------------------

def compile_c(source, output, flags, libraries):
    """Compile one C11 source with warnings as errors; libraries follow the source.

    Returns the compiler's diagnostics, empty on success.
    """
    compiler = os.environ.get('CC', 'cc')
    result = run([compiler, '-std=c11', '-Wall', '-Wextra', '-Werror', *flags, source,
                  '-o', output, *libraries])
    return '' if result.returncode == 0 else (result.stderr.strip() or f'exit {result.returncode}')


def must_compile(source, output, flags, libraries):
    diagnostics = compile_c(source, output, flags, libraries)
    if diagnostics:
        raise CheckError(f'cannot compile {Path(source).name}: {diagnostics}')


def traced(argv, trace, timeout=60):
    """Run with an empty environment under an exec/open trace; (status, stdout, stderr).

    The empty environment hides PATH from the exec, so the helpers are resolved here. A helper
    that is missing, or that is present but cannot trace, is a tooling error, never a verdict
    about the artifact; the traced program's own status and output are one.
    """
    helpers = {}
    for name in ('timeout', 'strace'):
        helpers[name] = shutil.which(name)
        if helpers[name] is None:
            raise CheckError(f'missing tool: {name}')
    command = ['/usr/bin/env', '-i', 'PATH=/nonexistent', helpers['timeout'],
               '--signal=KILL', str(timeout), helpers['strace'], '-f',
               '-e', 'trace=execve,execveat,open,openat', '-o', trace, *argv]
    result = run(command, env={})
    diagnostics = [line for line in result.stderr.splitlines() if line.startswith('strace: ')]
    if diagnostics or not Path(trace).is_file() or Path(trace).stat().st_size == 0:
        raise CheckError(f'strace cannot trace {Path(argv[0]).name}: '
                         + ('\n'.join(diagnostics) or 'no trace was written'))
    return result.returncode, result.stdout, result.stderr


def trace_problems(trace, program):
    """NATIVE-507: the traced process ran the given program and nothing else, without libjvm."""
    if 'libjvm' in trace.lower():
        yield 'the process tried to open libjvm'
    executions = [line for line in trace.splitlines() if re.search(r'\bexecve(?:at)?\(', line)]
    if len(executions) != 1 or f'execve("{program}"' not in executions[0] \
            or not executions[0].rstrip().endswith('= 0'):
        yield f'unexpected program execution: {executions}'


def client_verdict(mode, status, stdout, trace, program):
    """NATIVE-504/507: verdict over one run of library_client.c."""
    if status != 0 or f'client={mode} pass' not in stdout.splitlines():
        failures = [line for line in stdout.splitlines() if line.startswith('FAIL')]
        yield f'{mode} client exited {status}: {"; ".join(failures) or "no verdict line"}'
    yield from (f'{mode} client: {problem}' for problem in trace_problems(trace, program))


def run_client(library, source, header_directory, inventory, absent, output):
    """NATIVE-504/507: dlopen and link-time clients of the built binary, in an empty environment."""
    library = Path(library).resolve()
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    symbols = output / 'client-symbols.txt'
    symbols.write_text('\n'.join(inventory) + '\n')
    common = ['-D_GNU_SOURCE', '-I', header_directory]
    loaded = output / 'client-dlopen'
    # The dlopen client does not link the binary: a failure to build it is the tool's.
    must_compile(source, loaded, common, ['-ldl'])
    runs = [('dlopen', [loaded, 'dlopen', library, symbols, *absent])]
    linked = output / 'client-linked'
    unresolved = compile_c(source, linked, [*common, '-DSIRIX_CLIENT_LINKED'],
                           ['-L', library.parent, f'-l:{library.name}',
                            f'-Wl,-rpath,{library.parent}'])
    if not unresolved:
        runs.append(('linked', [linked, 'linked']))
    for mode, argv in runs:
        trace = output / f'client-{mode}.trace'
        status, stdout, stderr = traced(argv, trace)
        (output / f'client-{mode}.stdout.log').write_text(stdout)
        (output / f'client-{mode}.stderr.log').write_text(stderr)
        yield from client_verdict(mode, status, stdout, trace.read_text(), argv[0])
    if unresolved:
        yield f'linked client does not link against the binary: {" ".join(unresolved.split())}'


def probe_verdict(status, stdout, trace, program):
    """NATIVE-507: the engine flows returned 42 twice, shut down and tore the isolate down."""
    if status != 0:
        yield f'engine probe exited {status}'
    lines = stdout.splitlines()
    for required in PROBE_LINES:
        if required not in lines:
            yield f'engine probe did not report {required}'
    for shape in range(16):
        if f'cache_shape={shape} passed' not in lines:
            yield f'engine probe did not pass cache shape {shape}'
    yield from (f'engine probe: {problem}' for problem in trace_problems(trace, program))


def loaded_sections(library):
    """Size of each allocated code or data section of a binary, by name."""
    sizes = {}
    pattern = re.compile(r'\s*\[\s*\d+\]\s+(\S+)\s+(PROGBITS|NOBITS)\s+[0-9a-f]+\s+[0-9a-f]+\s+'
                         r'([0-9a-f]+)\s+[0-9a-f]+\s+([A-Za-z]*)\s')
    for line in tool_output(['readelf', '-SW', library]).splitlines():
        match = pattern.match(line)
        if match and 'A' in match.group(4):
            sizes[match.group(1)] = int(match.group(3), 16)
    return sizes


def image_problems(library, probe_library):
    """NATIVE-507: the published binary holds the image of the probe link, not the facade alone.

    Compared are the sections that carry the image: the allocated code and data sections
    (`PROGBITS`, `NOBITS`) of `loaded_sections`, less the PLT, GOT, unwind index and init/fini
    stubs. The dynamic symbol, string, hash, version and relocation tables, whose sizes follow the
    export list and not the image, are none of those, so the probe link may export any number of
    symbols of any length under any version node.
    """
    excluded = ('.plt', '.got', '.eh_frame', '.init', '.fini')
    product, probe = loaded_sections(library), loaded_sections(probe_library)
    compared = {name: size for name, size in probe.items() if not name.startswith(excluded)}
    if not compared:
        raise CheckError(f'{probe_library} has no code or data section to compare')
    for name, size in sorted(compared.items()):
        if product.get(name, 0) < size:
            yield (f'section {name} holds {product.get(name, 0)} bytes, the probe link {size}: '
                   'the image is not linked into the published binary')


def link_commands(log):
    """The recorded link commands by mode: {'probe': [...], 'product': [...]}."""
    commands = {}
    current = None
    for line in log.splitlines():
        if line.startswith('== '):
            current = commands.setdefault(line[3:], [])
        elif current is not None:
            current.append(line)
    return commands


def addition_problems(added, probe_exports):
    """What the product link appends: the probe's exports as roots, the facade, the SONAME."""
    if len(added) < 2:
        yield 'the product link does not add the facade object and the SONAME'
        return
    *roots, facade, soname = added
    if not facade.endswith('.o') or soname != f'-Wl,-soname,{PREVIEW_SONAME}':
        yield f'the product link adds {facade!r} and {soname!r}'
    prefix = '-Wl,--require-defined='
    foreign = [root for root in roots if not root.startswith(prefix)]
    if foreign:
        yield f'the product link adds {foreign} beside link roots, facade and SONAME'
    rooted = sorted(root[len(prefix):] for root in roots if root.startswith(prefix))
    if rooted != sorted(probe_exports):
        yield ('the link roots of the product are not the exports of the probe link: '
               f'{sorted(set(rooted) ^ set(probe_exports))}')


def replaced_arguments(probe, product):
    """Kinds of the arguments the product link replaces in GraalVM's command."""
    kinds = []
    for index, (original, replaced) in enumerate(zip(probe, product)):
        if original == replaced:
            continue
        if original.startswith('-Wl,--version-script') and replaced.startswith(
                '-Wl,--version-script'):
            kinds.append('exports')
        elif index > 0 and probe[index - 1] == '-o':
            kinds.append('output')
        else:
            kinds.append(f'{original} -> {replaced}')
    return sorted(kinds)


def probe_link_problems(log, probe_exports):
    """NATIVE-507: probe and product links differ only in export list, facade, SONAME, output.

    The product also names every symbol the probe link exports as a required link root.
    """
    commands = link_commands(log)
    if sorted(commands) != ['probe', 'product']:
        yield f'link log records {sorted(commands)}, required a probe and a product link'
        return
    probe, product = commands['probe'], commands['product']
    yield from addition_problems(product[len(probe):], probe_exports)
    replaced = replaced_arguments(probe, product)
    if replaced != ['exports', 'output']:
        yield f'probe and product links differ beyond export list and output: {replaced}'


def run_probe(library, probe_directory, smoke, link_log, output):
    """NATIVE-507: the I2 engine flows against the probe link of the same image object."""
    probe_directory = Path(probe_directory).resolve()
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    probe_library = probe_directory / 'libsirix_smoke.so'
    defined, _ = dynamic_symbols(probe_library)
    yield from probe_link_problems(read_text(link_log),
                                   [record['name'] for record in defined])
    yield from image_problems(library, probe_library)
    program = output / 'probe-smoke'
    must_compile(smoke, program, ['-DQUERY_SMOKE', '-I', probe_directory],
                 ['-L', probe_directory, '-lsirix_smoke', f'-Wl,-rpath,{probe_directory}'])
    database = output / 'probe-db'
    if database.exists():
        raise CheckError(f'probe database already exists: {database}')
    trace = output / 'probe.trace'
    status, stdout, stderr = traced([program, database], trace)
    (output / 'probe.stdout.log').write_text(stdout)
    (output / 'probe.stderr.log').write_text(stderr)
    yield from probe_verdict(status, stdout, trace.read_text(), program)


# --- command line --------------------------------------------------------------------------------

def load_json(path):
    try:
        return json.loads(read_text(path))
    except ValueError as failure:
        raise CheckError(f'cannot read {path}: {failure}') from failure


def load_dependencies(path):
    """The classpath entries of the dependencies file, every field this module reads checked."""
    entries = load_json(path)
    if not isinstance(entries, list) or not entries:
        raise CheckError(f'{path} does not hold a nonempty list of classpath entries')
    for entry in entries:
        if not isinstance(entry, dict):
            raise CheckError(f'{path} holds a classpath entry that is not an object: {entry!r}')
        if not isinstance(entry.get('path'), str) or not entry['path']:
            raise CheckError(f'{path} holds a classpath entry without a path: {entry!r}')
        if entry.get('coordinates') is not None and not isinstance(entry['coordinates'], str):
            raise CheckError(f'{path} holds a classpath entry whose coordinates are not a '
                             f'string: {entry!r}')
    return entries


def command_manifest(options):
    manifest = write_manifest(options.library, load_json(options.build_output),
                              load_dependencies(options.dependencies), options.output)
    artifact = manifest['artifact']
    print(f'{artifact["file"]}: {artifact["bytes"]} bytes, sha256 {artifact["sha256"]}')
    return 0


def summary(manifest):
    """Markdown for the CI job summary (NATIVE-506)."""
    artifact, build, toolchain = manifest['artifact'], manifest['build'], manifest['toolchain']
    snapshots = [record['name'] for record in manifest['dependencies'] if record['snapshot']]
    return '\n'.join([
        '### libsirix shared library',
        '',
        '| | |',
        '|---|---|',
        f'| File | `{artifact["file"]}` (SONAME `{artifact["soname"]}`) |',
        f'| Size | {artifact["bytes"]} bytes ({artifact["bytes"] / 1048576:.2f} MiB) |',
        f'| SHA-256 | `{artifact["sha256"]}` |',
        f'| Dependencies | {", ".join(f"`{name}`" for name in artifact["needed"])} |',
        f'| Newest glibc symbol version | {artifact["glibc"]} |',
        f'| Exported symbols | {len(artifact["exports"])} |',
        f'| ABI version / capabilities | {artifact["abiVersion"]:#010x} / '
        f'{artifact["capabilities"]} |',
        f'| Builder | {toolchain["graalvm"]}, `{toolchain["cpuTarget"]}`, '
        f'-O{toolchain["optimization"]}, {toolchain["garbageCollector"]} |',
        f'| Build time | {build["wallSeconds"]:.0f} s |',
        f'| Builder peak RSS | {build["peakRssBytes"] / 1073741824:.2f} GiB |',
        f'| Classpath artifacts | {len(manifest["dependencies"])} '
        f'(SNAPSHOT: {", ".join(snapshots) or "none"}) |',
        '',
    ])


def command_verify(options):
    findings = Findings()
    library = Path(options.library)
    manifest = load_json(options.manifest)
    well_shaped = not list(shape_problems(manifest))
    inventory = read_list(options.symbols)
    dependencies = load_dependencies(options.dependencies)
    facts = artifact_facts(library)
    findings.check('NATIVE-502', 'build inputs',
                   check_inputs([entry['path'] for entry in dependencies],
                                read_list(options.metadata_inventory)))
    if well_shaped:
        findings.check('NATIVE-503', 'toolchain',
                       check_toolchain(manifest['toolchain'], toolchain_pin(options.workflows),
                                       options.properties))
        findings.check('NATIVE-503', 'processor features',
                       missing_cpu_features(library.read_bytes(), library.name))
        findings.check('NATIVE-503', 'dependency records',
                       check_dependencies(manifest['dependencies'], dependencies))
    findings.check('NATIVE-504', 'exported symbols', check_exports(library, inventory))
    findings.check('NATIVE-504', 'preview identity', check_identity(facts))
    findings.check('NATIVE-505', 'host paths',
                   check_host_paths([library, options.manifest],
                                    host_prefixes(options.host_path)))
    findings.check('NATIVE-505', 'dynamic section',
                   check_dynamic(library, read_list(options.needed)))
    findings.check('NATIVE-506', 'manifest', check_manifest(manifest, library))
    findings.check('NATIVE-504/507', 'loader clients',
                   run_client(library, CLIENT_SOURCE, HEADER_DIRECTORY, inventory,
                              ABSENT_SYMBOLS, options.output_dir))
    findings.check('NATIVE-507', 'engine probe',
                   run_probe(library, options.probe_directory, SMOKE_SOURCE,
                             options.link_log, options.output_dir))
    for requirement, name in findings.passed:
        print(f'PASS {requirement} {name}')
    for requirement, name, problem in findings.failures:
        print(f'FAIL {requirement} {name}: {problem}')
    if findings.failures:
        return 1
    if options.summary:
        with open(options.summary, 'a') as stream:
            stream.write(summary(manifest))
    print('PASS: NativeLibraryArtifact')
    return 0


def command_pin(options):
    """NATIVE-503: the one pin of the workflows, on stdout and as a GitHub step output.

    The step output is the `name=value` line format of `$GITHUB_OUTPUT`, appended only once the
    pin is known, so a run that cannot read it leaves the file as it found it.
    """
    pin = toolchain_pin(options.workflows)
    if options.github_output is not None:
        with open(options.github_output, 'a') as stream:
            stream.write(f'version={pin}\n')
    print(pin)
    return 0


def parser():
    top = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = top.add_subparsers(dest='command', required=True)
    pin = commands.add_parser('pin', help='print the GraalVM pin of the workflows')
    pin.add_argument('--workflows', default=ROOT / '.github/workflows')
    pin.add_argument('--github-output', help='append `version=<pin>` to this step-output file')
    manifest = commands.add_parser('manifest', help='write the manifest of a built binary')
    manifest.add_argument('--library', required=True)
    manifest.add_argument('--build-output', required=True)
    manifest.add_argument('--dependencies', required=True)
    manifest.add_argument('--output', required=True)
    verify = commands.add_parser('verify', help='check a built binary')
    verify.add_argument('--library', required=True)
    verify.add_argument('--manifest', required=True)
    verify.add_argument('--dependencies', required=True)
    verify.add_argument('--host-path', action='append', required=True)
    verify.add_argument('--output-dir', required=True)
    verify.add_argument('--probe-directory', required=True)
    verify.add_argument('--link-log', required=True)
    verify.add_argument('--summary')
    verify.add_argument('--symbols', default=ROOT / 'tests/native/symbols.txt')
    verify.add_argument('--needed', default=ROOT / 'bundles/sirix-native/needed-libraries.txt')
    verify.add_argument('--metadata-inventory',
                        default=ROOT / 'bundles/sirix-native/native-image-metadata.txt')
    verify.add_argument('--properties', default=ROOT / (
        'bundles/sirix-native/src/main/resources/META-INF/native-image/io.sirix/sirix-native/'
        'native-image.properties'))
    verify.add_argument('--workflows', default=ROOT / '.github/workflows')
    return top


def main(argv=None):
    options = parser().parse_args(argv)
    try:
        if options.command == 'pin':
            return command_pin(options)
        if options.command == 'manifest':
            return command_manifest(options)
        return command_verify(options)
    except (CheckError, OSError) as failure:
        print(f'check_library: {failure}', file=sys.stderr)
        return 2
    except Exception as failure:
        print(f'check_library: {type(failure).__name__}: {failure}', file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
