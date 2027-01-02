"""NativeLibraryArtifact contract tests (NATIVE-502 to NATIVE-507; LIBRARY.md).

Each test derives from a requirement of spec/NATIVE-embedded-c-api.md, section 2.5. The fixtures
are real shared libraries: the repository's C facade, linked by the repository's link driver over
a stand-in image object, and scripted mutations of the facade, the export list and the link. No
GraalVM is needed; the workflow runs the same checker against the real image.
"""

import contextlib
import gzip
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE))
import check_library as checker  # noqa: E402

FACADE = ROOT / 'bundles/sirix-native/src/main/c/sirix.c'
DRIVER = ROOT / 'bundles/sirix-native/src/main/sh/link-driver.sh'
PROPERTIES = ROOT / ('bundles/sirix-native/src/main/resources/META-INF/native-image/io.sirix/'
                     'sirix-native/native-image.properties')
INVENTORY = checker.read_list(HERE / 'symbols.txt')
CC = shutil.which(os.environ.get('CC', 'cc'))

# Stands in for the GraalVM image object: the isolate functions and the I2 probe entry points.
ENGINE = r'''
#include <stdio.h>
#include "libsirix_smoke.h"
/* The image payload: large enough that a link without it is told apart by its section sizes. */
static const unsigned char image_heap[IMAGE_BYTES] = {42};
/* The processor features the image requires, as GraalVM writes them. */
__attribute__((used)) static const char image_features[] =
    "CX8, CMOV, FXSR, MMX, SSE, SSE2, SSE4_2, AVX, AVX2, " FEATURES "BMI1, BMI2";
int graal_create_isolate(void *parameters, graal_isolate_t **isolate, graal_isolatethread_t **thread) {
  (void)parameters; *isolate = (graal_isolate_t *)1; *thread = (graal_isolatethread_t *)1; return 0;
}
int graal_tear_down_isolate(graal_isolatethread_t *thread) { (void)thread; return TEARDOWN; }
int smoke_core(graal_isolatethread_t *thread, char *path) {
  (void)thread; (void)path;
  for (int shape = 0; shape < SHAPES; shape++) printf("cache_shape=%d passed\n", shape);
  fflush(stdout);
  return CORE + image_heap[0] - 42;
}
int smoke_query(graal_isolatethread_t *thread, char *path) { (void)thread; (void)path; return 42; }
int smoke_shutdown(graal_isolatethread_t *thread) { (void)thread; return 0; }
void smoke_threads(graal_isolatethread_t *thread) { (void)thread; }
'''
ENGINE_HEADER = '''
typedef struct graal_isolate graal_isolate_t;
typedef struct graal_isolatethread graal_isolatethread_t;
int graal_create_isolate(void *, graal_isolate_t **, graal_isolatethread_t **);
int graal_tear_down_isolate(graal_isolatethread_t *);
int smoke_core(graal_isolatethread_t *, char *);
int smoke_query(graal_isolatethread_t *, char *);
int smoke_shutdown(graal_isolatethread_t *);
void smoke_threads(graal_isolatethread_t *);
'''
ENGINE_SYMBOLS = ('graal_create_isolate', 'graal_tear_down_isolate', 'smoke_core', 'smoke_query',
                  'smoke_shutdown', 'smoke_threads')
ABSENT = ['graal_create_isolate', 'smoke_core']
PROBE_STDOUT = (''.join(f'cache_shape={shape} passed\n' for shape in range(16))
                + 'core_answer=42\nquery_answer=42\nlibjvm_loaded=0\nsnapshot_shutdown=0\n'
                'teardown_begin\nteardown_result=0\n')
BUILD_OUTPUT = {
    'general_info': {'graalvm_version': 'Oracle GraalVM 25.6.5.1+4.1', 'java_version': '25.0.5.1',
                     'c_compiler': 'link-driver.sh (linux, x86_64, 13.3.0)',
                     'garbage_collector': 'Serial GC',
                     'graal_compiler': {'march': 'x86-64-v3', 'optimization_level': '2'}},
    'image_details': {'code_area': {'bytes': 30}, 'image_heap': {'bytes': 20}, 'total_bytes': 60},
    'resource_usage': {'total_secs': 247.5, 'memory': {'peak_rss_bytes': 3856318464}},
}


def version_script(names):
    return '{\n  global:\n' + ''.join(f'    {name};\n' for name in names) + '  local:\n    *;\n};\n'


def cc(*arguments):
    result = subprocess.run([CC, *map(str, arguments)], capture_output=True, text=True)
    if result.returncode != 0:
        raise AssertionError(f'fixture does not compile: {result.stderr}')


def mutate(text, old, new):
    """A scripted mutation must still apply to the facade, or the fixture is stale."""
    if text.count(old) != 1:
        raise AssertionError(f'stale mutation fixture: {old!r} occurs {text.count(old)} times')
    return text.replace(old, new)


class Build:
    """One facade build through the link driver: product, probe link and link log."""

    def __init__(self, directory, facade=None, exports=INVENTORY, soname='libsirix.so.0',
                 link=(), engine_defines=()):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.probe = self.directory / 'probe'
        self.probe.mkdir()
        (self.probe / 'libsirix_smoke.h').write_text(ENGINE_HEADER)
        source = self.directory / 'sirix.c'
        source.write_text(FACADE.read_text() if facade is None else facade)
        engine = self.directory / 'engine.c'
        engine.write_text(ENGINE)
        defines = {'TEARDOWN': '0', 'CORE': '42', 'SHAPES': '16', 'IMAGE_BYTES': '262144',
                   'FEATURES': '"CLMUL, "'}
        defines.update(dict(engine_defines))
        cc('-fPIC', '-I', self.probe, *(f'-D{key}={value}' for key, value in defines.items()),
           '-c', engine, '-o', self.directory / 'engine.o')
        cc('-std=c11', '-O2', '-fPIC', '-fvisibility=hidden', '-Wall', '-Wextra', '-Werror',
           '-I', ROOT / 'include', '-c', source, '-o', self.directory / 'sirix.o')
        (self.directory / 'exports.map').write_text(version_script(exports))
        (self.directory / 'graalvm.list').write_text(version_script(ENGINE_SYMBOLS))
        self.library = self.directory / 'libsirix.so.0'
        self.log = self.directory / 'link-commands.txt'
        # native-image forwards PATH and the -E variables to the compiler, nothing else.
        environment = {
            'PATH': os.environ['PATH'],
            'SIRIX_NATIVE_CC': CC,
            'SIRIX_NATIVE_EXPORTS': str(self.directory / 'exports.map'),
            'SIRIX_NATIVE_FACADE': str(self.directory / 'sirix.o'),
            'SIRIX_NATIVE_SONAME': soname,
            'SIRIX_NATIVE_PROBE': str(self.probe / 'libsirix_smoke.so'),
            'SIRIX_NATIVE_LINK_LOG': str(self.log),
        }
        # The shape of GraalVM 25.6's shared link: options, version script, output, object, -shared.
        result = subprocess.run(
            [str(DRIVER), '-z', 'noexecstack', '-Wl,--gc-sections',
             f'-Wl,--version-script,{self.directory / "graalvm.list"}', '-o', str(self.library),
             str(self.directory / 'engine.o'), '-shared', *link],
            capture_output=True, text=True, env=environment)
        if result.returncode != 0:
            raise AssertionError(f'fixture does not link: {result.stderr}')

    def facts(self):
        return checker.artifact_facts(self.library)

    def probe_exports(self):
        defined, _ = checker.dynamic_symbols(self.probe / 'libsirix_smoke.so')
        return [record['name'] for record in defined]

    def probe_run(self):
        return list(checker.run_probe(self.library, self.probe, HERE / 'smoke.c', self.log,
                                      self.directory / 'probe-run'))

    def clients(self, absent=ABSENT):
        return list(checker.run_client(self.library, HERE / 'library_client.c', ROOT / 'include',
                                       INVENTORY, absent, self.directory / 'verify'))


class Fixtures(unittest.TestCase):
    """A temporary directory per test class and the unmutated build."""

    @classmethod
    def setUpClass(cls):
        cls.scratch = tempfile.TemporaryDirectory(prefix='libsirix-check-')
        cls.addClassCleanup(cls.scratch.cleanup)
        cls.root = Path(cls.scratch.name).resolve()
        cls.counter = 0
        cls.good = Build(cls.root / 'good')

    @classmethod
    def directory(cls):
        cls.counter += 1
        return cls.root / f'case-{cls.counter}'

    def build(self, **options):
        return Build(self.directory(), **options)

    def synthetic(self, functions=INVENTORY, data=(), soname='libsirix.so.0', link=(), body=''):
        """A library defined without the facade, for symbol kinds and dynamic-section cases."""
        directory = self.directory()
        directory.mkdir()
        source = directory / 'synthetic.c'
        source.write_text(body + ''.join(f'int {name}(void) {{ return 0; }}\n' for name in functions)
                          + ''.join(f'int {name} = 1;\n' for name in data))
        library = directory / 'libsirix.so.0'
        cc('-fPIC', '-shared', source, '-o', library, f'-Wl,-soname,{soname}', *link)
        return library


class LinkDriverTest(Fixtures):
    """NATIVE-504, NATIVE-507: one image object, two links that differ only as specified."""

    def recorder(self):
        directory = self.directory()
        directory.mkdir()
        record = directory / 'argv.txt'
        compiler = directory / 'cc'
        compiler.write_text(f'#!/bin/sh\nfor a in "$@"; do printf \'%s\\n\' "$a"; done >> {record}\n'
                            f'echo END >> {record}\n')
        compiler.chmod(0o755)
        for name in ('exports.map', 'sirix.o'):
            (directory / name).write_text('')
        # GraalVM writes quoted names; an unquoted one is accepted too.
        (directory / 'graalvm.list').write_text(
            '{\nglobal:\n"graal_create_isolate";\n"IsolateEnterStub__A_0024B__c";\nsbom;\n'
            'local: *;\n};\n')
        self.script = f'-Wl,--version-script,{directory / "graalvm.list"}'
        self.roots = ['-Wl,--require-defined=graal_create_isolate',
                      '-Wl,--require-defined=IsolateEnterStub__A_0024B__c',
                      '-Wl,--require-defined=sbom']
        environment = {'SIRIX_NATIVE_CC': str(compiler),
                       'SIRIX_NATIVE_EXPORTS': str(directory / 'exports.map'),
                       'SIRIX_NATIVE_FACADE': str(directory / 'sirix.o'),
                       'SIRIX_NATIVE_SONAME': 'libsirix.so.0',
                       'SIRIX_NATIVE_PROBE': str(directory / 'probe.so'),
                       'SIRIX_NATIVE_LINK_LOG': str(directory / 'log')}
        return directory, record, environment

    def drive(self, environment, *arguments):
        return subprocess.run([str(DRIVER), *arguments], capture_output=True, text=True,
                              env=environment)

    def test_a_compilation_reaches_the_compiler_unchanged(self):
        directory, record, environment = self.recorder()
        arguments = ['-c', 'query.c', '-o', 'query.o', '-Wl,--version-script,ignored']
        self.assertEqual(0, self.drive(environment, *arguments).returncode)
        self.assertEqual(arguments + ['END'], record.read_text().splitlines())

    def test_the_product_link_replaces_the_export_list_and_adds_roots_facade_and_soname(self):
        directory, record, environment = self.recorder()
        link = ['-z', 'noexecstack', self.script, '-o', 'out.so', 'image.o', 'libjava.a',
                '-shared', '-lz']
        self.assertEqual(0, self.drive(environment, *link).returncode)
        product = record.read_text().split('END\n')[1]
        self.assertEqual(
            ['-z', 'noexecstack', f'-Wl,--version-script,{directory / "exports.map"}', '-o',
             'out.so', 'image.o', 'libjava.a', '-shared', '-lz', *self.roots,
             str(directory / 'sirix.o'), '-Wl,-soname,libsirix.so.0'],
            product.splitlines())

    def test_the_probe_link_is_graalvms_command_with_another_output(self):
        directory, record, environment = self.recorder()
        environment['SIRIX_NATIVE_PROBE'] = '/probe/libsirix_smoke.so'
        script = self.script.replace('--version-script,', '--version-script=')
        link = [script, '-o', 'out.so', 'image.o', '-shared']
        self.assertEqual(0, self.drive(environment, *link).returncode)
        probe, product = record.read_text().split('END\n')[:2]
        self.assertEqual([script, '-o', '/probe/libsirix_smoke.so', 'image.o', '-shared'],
                         probe.splitlines())
        self.assertEqual('out.so', product.splitlines()[2])
        self.assertEqual([], list(checker.probe_link_problems(
            (directory / 'log').read_text(),
            ['graal_create_isolate', 'IsolateEnterStub__A_0024B__c', 'sbom'])))

    def test_a_shared_link_without_one_of_its_variables_is_refused(self):
        """NATIVE-507 needs both links and the recorded commands of every shared build."""
        for variable in ('SIRIX_NATIVE_CC', 'SIRIX_NATIVE_EXPORTS', 'SIRIX_NATIVE_FACADE',
                         'SIRIX_NATIVE_SONAME', 'SIRIX_NATIVE_PROBE', 'SIRIX_NATIVE_LINK_LOG'):
            with self.subTest(variable):
                directory, record, environment = self.recorder()
                del environment[variable]
                result = self.drive(environment, self.script, '-o', 'out.so', 'image.o', '-shared')
                self.assertEqual(1, result.returncode, result.stdout)
                self.assertEqual(f'link-driver: {variable} is not set', result.stderr.strip())
                self.assertFalse(record.exists())

    def test_a_link_the_driver_does_not_understand_is_refused_before_linking(self):
        directory, record, environment = self.recorder()
        script = self.script
        for link in (['-o', 'out.so', 'image.o', '-shared'],
                     [script, script, '-o', 'out.so', 'image.o', '-shared'],
                     [script, 'image.o', '-shared'],
                     [script, '-o', 'a.so', '-o', 'b.so', 'image.o', '-shared']):
            with self.subTest(link=link):
                result = self.drive(environment, *link)
                self.assertEqual(1, result.returncode)
                self.assertIn('link-driver: expected one', result.stderr)
        (directory / 'empty.list').write_text('{\nglobal:\nlocal: *;\n};\n')
        for name, expected in (('absent.list', 'is not a file'), ('empty.list', 'names no symbol')):
            with self.subTest(name):
                result = self.drive(environment, f'-Wl,--version-script,{directory / name}',
                                    '-o', 'out.so', 'image.o', '-shared')
                self.assertEqual(1, result.returncode)
                self.assertIn(expected, result.stderr)
        self.assertFalse(record.exists())

    def test_a_missing_setting_or_input_is_refused_before_linking(self):
        directory, record, environment = self.recorder()
        link = [self.script, '-o', 'out.so', 'image.o', '-shared']
        for name in ('SIRIX_NATIVE_CC', 'SIRIX_NATIVE_EXPORTS', 'SIRIX_NATIVE_FACADE',
                     'SIRIX_NATIVE_SONAME'):
            with self.subTest(unset=name):
                reduced = {key: value for key, value in environment.items() if key != name}
                result = self.drive(reduced, *link)
                self.assertEqual(1, result.returncode)
                self.assertIn(name, result.stderr)
        for name in ('SIRIX_NATIVE_EXPORTS', 'SIRIX_NATIVE_FACADE'):
            with self.subTest(missing=name):
                result = self.drive(dict(environment, **{name: str(directory / 'absent')}), *link)
                self.assertEqual(1, result.returncode)
                self.assertIn('is not a file', result.stderr)
        self.assertFalse(record.exists())

    def test_the_real_links_differ_only_in_export_list_output_roots_facade_and_soname(self):
        self.assertEqual(sorted(ENGINE_SYMBOLS), sorted(self.good.probe_exports()))
        self.assertEqual([], list(checker.probe_link_problems(self.good.log.read_text(),
                                                              self.good.probe_exports())))

    def test_a_probe_link_that_differs_otherwise_is_rejected(self):
        log = self.good.log.read_text()
        probe, product = log.split('== product\n')
        root = '-Wl,--require-defined=smoke_core\n'
        cases = {
            'no probe': '== product\n' + product,
            'no facade': probe + '== product\n' + '\n'.join(product.splitlines()[:-2]) + '\n',
            'another object': probe.replace('engine.o', 'other.o') + '== product\n' + product,
            'another soname': probe + '== product\n' + product.replace('libsirix.so.0',
                                                                         'libsirix.so.1'),
            'same exports': probe + '== product\n' + product.replace('exports.map',
                                                                       'graalvm.list'),
            'a missing root': probe + '== product\n' + mutate(product, root, ''),
            'no roots': probe + '== product\n' + '\n'.join(
                line for line in product.splitlines() if 'require-defined' not in line) + '\n',
            'a foreign option': probe + '== product\n' + mutate(product, root,
                                                                root + '-Wl,--no-gc-sections\n'),
        }
        for name, mutated in cases.items():
            with self.subTest(name):
                self.assertNotEqual([], list(checker.probe_link_problems(
                    mutated, self.good.probe_exports())))
        self.assertNotEqual([], list(checker.probe_link_problems(
            log, [*self.good.probe_exports(), 'JNI_CreateJavaVM'])))

    def test_the_published_binary_holds_the_image_of_the_probe_link(self):
        probe = self.good.probe / 'libsirix_smoke.so'
        self.assertEqual([], list(checker.image_problems(self.good.library, probe)))
        self.assertGreaterEqual(checker.loaded_sections(self.good.library)['.rodata'], 262144)

    STUB_EXPORTS = tuple(f'IsolateEnterStub__io_0024sirix_0024Engine_0024entry_{number:03d}'
                         for number in range(200))

    def alternative_probe(self, exports, node=''):
        """Another link of the same image object: more exported names, not one byte more code."""
        directory = self.directory()
        directory.mkdir()
        script = directory / 'graalvm.list'
        script.write_text(f'{node} {{\n  global:\n'
                          + ''.join(f'    {name};\n' for name in (*ENGINE_SYMBOLS, *exports))
                          + '  local:\n    *;\n};\n')
        probe = directory / 'libsirix_smoke.so'
        cc('-shared', '-Wl,--gc-sections', f'-Wl,--version-script,{script}',
           *(f'-Wl,--defsym={name}=smoke_core' for name in exports),
           '-o', probe, self.good.directory / 'engine.o')
        return probe

    def test_a_probe_that_exports_far_more_and_longer_names_holds_the_image(self):
        probe = self.alternative_probe(self.STUB_EXPORTS)
        exported, _ = checker.dynamic_symbols(probe)
        published, _ = checker.dynamic_symbols(self.good.library)
        self.assertGreater(sum(len(record['name']) for record in exported),
                           10 * sum(len(record['name']) for record in published))
        self.assertGreaterEqual(checker.loaded_sections(probe)['.rodata'], 262144)
        self.assertEqual([], list(checker.image_problems(self.good.library, probe)))

    def test_a_probe_whose_version_script_names_a_node_holds_the_image(self):
        probe = self.alternative_probe(self.STUB_EXPORTS, 'SIRIX_PREVIEW_0')
        exported, _ = checker.dynamic_symbols(probe)
        published, _ = checker.dynamic_symbols(self.good.library)
        self.assertIn('SIRIX_PREVIEW_0', {record['version'] for record in exported})
        self.assertEqual({''}, {record['version'] for record in published})
        self.assertEqual([], list(checker.image_problems(self.good.library, probe)))

    def test_a_link_without_roots_publishes_the_facade_alone_and_is_rejected(self):
        # The command the driver issued before it named link roots: the linker's section
        # collection drops the whole image, because the preview facade references none of it.
        directory = self.good.directory
        rootless = self.directory()
        rootless.mkdir()
        cc('-Wl,--gc-sections', f'-Wl,--version-script,{directory / "exports.map"}', '-o',
           rootless / 'libsirix.so.0', directory / 'engine.o', '-shared', directory / 'sirix.o',
           '-Wl,-soname,libsirix.so.0')
        self.assertEqual([], list(checker.check_exports(rootless / 'libsirix.so.0', INVENTORY)))
        problems = list(checker.image_problems(rootless / 'libsirix.so.0',
                                               self.good.probe / 'libsirix_smoke.so'))
        self.assertTrue(problems)
        for problem in problems:
            self.assertIn('the image is not linked into the published binary', problem)
        self.assertTrue(any(problem.startswith('section .rodata holds ') for problem in problems))
        probed = list(checker.run_probe(rootless / 'libsirix.so.0', self.good.probe,
                                        HERE / 'smoke.c', self.good.log, rootless / 'probe-run'))
        self.assertEqual(problems, probed)

    def test_an_image_smaller_than_the_probe_links_is_rejected(self):
        smaller = self.build(engine_defines=[('IMAGE_BYTES', '200000')])
        problems = list(checker.image_problems(smaller.library,
                                               self.good.probe / 'libsirix_smoke.so'))
        self.assertEqual(1, len(problems), problems)
        self.assertRegex(problems[0], r'^section \.rodata holds 2\d{5} bytes, the probe link 26\d{4}: ')


class ExportsTest(Fixtures):
    """NATIVE-504: the inventory's functions, each global with default visibility, nothing else."""

    def test_the_facade_exports_exactly_the_inventory(self):
        self.assertEqual([], list(checker.check_exports(self.good.library, INVENTORY)))
        self.assertEqual(30, len(INVENTORY))

    def test_an_added_export_is_rejected(self):
        problems = list(checker.check_exports(
            self.build(exports=[*INVENTORY, 'smoke_core']).library, INVENTORY))
        self.assertEqual(['unexpected export: smoke_core'], problems)

    def test_a_dropped_export_is_rejected(self):
        problems = list(checker.check_exports(
            self.build(exports=INVENTORY[:-1]).library, INVENTORY))
        self.assertEqual([f'missing export: {INVENTORY[-1]}'], problems)

    def test_graalvms_own_export_list_is_rejected(self):
        problems = list(checker.check_exports(self.good.probe / 'libsirix_smoke.so', INVENTORY))
        self.assertIn('unexpected export: graal_create_isolate', problems)
        self.assertIn('unexpected export: smoke_core', problems)
        self.assertIn('missing export: sirix_abi_version', problems)
        self.assertEqual(30 + len(ENGINE_SYMBOLS), len(problems))

    def test_an_inventory_name_that_is_not_a_function_is_rejected(self):
        library = self.synthetic(functions=INVENTORY[:-1], data=[INVENTORY[-1]])
        self.assertEqual([f'{INVENTORY[-1]} is OBJECT/GLOBAL/DEFAULT, required FUNC/GLOBAL/DEFAULT'],
                         list(checker.check_exports(library, INVENTORY)))

    def test_an_export_too_large_for_the_decimal_size_column_is_rejected(self):
        """readelf prints st_size in hexadecimal above 99,999; the row must still be read."""
        library = self.synthetic(body='char oversized[200000] = {1};\n')
        defined, _ = checker.dynamic_symbols(library)
        self.assertEqual([('oversized', 'OBJECT')],
                         [(record['name'], record['type']) for record in defined
                          if record['name'] == 'oversized'])
        self.assertEqual(['unexpected export: oversized'],
                         list(checker.check_exports(library, INVENTORY)))
        self.assertIn('oversized', checker.artifact_facts(library)['exports'])

    def test_a_symbol_table_row_that_cannot_be_read_stops_the_check(self):
        table = ("\nSymbol table '.dynsym' contains 3 entries:\n"
                 '   Num:    Value          Size Type    Bind   Vis      Ndx Name\n'
                 '     0: 0000000000000000     0 NOTYPE  LOCAL  DEFAULT  UND \n'
                 '     1: 00000000000010f9    15 FUNC    GLOBAL DEFAULT   10 sirix_abi_version\n'
                 '     2: 0000000000004020 ??? OBJECT  GLOBAL DEFAULT   19 sbom\n')
        with mock.patch.object(checker, 'tool_output', return_value=table):
            with self.assertRaisesRegex(checker.CheckError, 'unreadable .dynsym row'):
                checker.dynamic_symbols(self.good.library)

    def test_an_unnamed_row_other_than_entry_zero_stops_the_check(self):
        table = ("\nSymbol table '.dynsym' contains 2 entries:\n"
                 '   Num:    Value          Size Type    Bind   Vis      Ndx Name\n'
                 '     1: 0000000000004020 0x30d40 OBJECT  GLOBAL DEFAULT   19 \n')
        with mock.patch.object(checker, 'tool_output', return_value=table):
            with self.assertRaisesRegex(checker.CheckError, 'unnamed .dynsym entry 1'):
                checker.dynamic_symbols(self.good.library)

    def test_a_weak_or_protected_inventory_function_is_rejected(self):
        for attribute, expected in (('weak', 'FUNC/WEAK/DEFAULT'),
                                    ('visibility("protected")', 'FUNC/GLOBAL/PROTECTED')):
            with self.subTest(attribute):
                library = self.synthetic(
                    functions=INVENTORY[1:],
                    body=f'__attribute__(({attribute})) int {INVENTORY[0]}(void) {{ return 0; }}\n')
                self.assertEqual([f'{INVENTORY[0]} is {expected}, required FUNC/GLOBAL/DEFAULT'],
                                 list(checker.check_exports(library, INVENTORY)))


class PreviewContractTest(Fixtures):
    """NATIVE-504: ABI 0.1, no capability, and a refusal that touches only its outputs."""

    def test_the_preview_identifies_itself_and_refuses_every_other_function(self):
        self.assertEqual([], self.good.clients())
        facts = self.good.facts()
        self.assertEqual((1, 0, 'libsirix.so.0'),
                         (facts['abiVersion'], facts['capabilities'], facts['soname']))
        self.assertEqual([], list(checker.check_identity(facts)))

    def test_a_preview_must_not_carry_the_stable_soname(self):
        for soname in ('libsirix.so.1', 'libsirix.so'):
            with self.subTest(soname):
                problems = list(checker.check_identity(self.build(soname=soname).facts()))
                self.assertEqual([f"SONAME is '{soname}', a preview carries libsirix.so.0"],
                                 problems)

    def test_a_library_without_identity_functions_reports_no_identity(self):
        facts = checker.artifact_facts(self.good.probe / 'libsirix_smoke.so')
        self.assertIn('the binary cannot be loaded or lacks the identity functions',
                      list(checker.check_identity(facts)))

    def test_identity_mutations_are_rejected_by_checker_and_client(self):
        cases = {
            'stable major': ('#define SIRIX_PREVIEW_ABI_MAJOR 0', '#define SIRIX_PREVIEW_ABI_MAJOR 1'),
            'minor zero': ('#define SIRIX_PREVIEW_ABI_MINOR 1', '#define SIRIX_PREVIEW_ABI_MINOR 0'),
            'a capability': ('#define SIRIX_PREVIEW_CAPABILITIES UINT64_C(0)',
                             '#define SIRIX_PREVIEW_CAPABILITIES UINT64_C(1)'),
        }
        for name, (old, new) in cases.items():
            with self.subTest(name):
                build = self.build(facade=mutate(FACADE.read_text(), old, new))
                self.assertNotEqual([], list(checker.check_identity(build.facts())))
                self.assertNotEqual([], build.clients())

    def test_refusal_mutations_are_rejected_by_the_client(self):
        detach = ('  (void)ctx; (void)err;\n  return refuse(NULL, NULL);\n}\n\n'
                  'SIRIX_API sirix_status_t SIRIX_CALL sirix_runtime_destroy(')
        cases = {
            'returns OK': ('  return SIRIX_UNSUPPORTED;', '  return SIRIX_OK;'),
            'returns another error': ('  return SIRIX_UNSUPPORTED;', '  return SIRIX_INTERNAL;'),
            'leaves the first output': ('    *first = 0;', '    (void)first;'),
            'leaves the second output': ('    *second = 0;', '    (void)second;'),
            'writes a nonzero output': ('    *first = 0;', '    *first = 1;'),
            'dereferences a null output': ('  if (first != NULL) {', '  {'),
            'zeroes one of two outputs': (
                '(void)selector; (void)err;\n  return refuse(trx, revision);',
                '(void)selector; (void)err; (void)revision;\n  return refuse(trx, NULL);'),
            'writes the error record': (
                detach, detach.replace('(void)err;', 'err->code = SIRIX_UNSUPPORTED;')),
            'writes the destination buffer': (
                '  (void)ctx; (void)dst; (void)capacity; (void)err;\n  return refuse(needed, NULL);',
                '  (void)ctx; (void)capacity; (void)err; dst[0] = 0;\n  return refuse(needed, NULL);'),
            'writes the chunk record': (
                '(void)capacity; (void)chunk; (void)err;',
                '(void)capacity; (void)err; chunk->flags = 0;'),
            'reads an input buffer': (
                '  (void)ctx; (void)trx; (void)node_key; (void)action; (void)json; (void)len; '
                '(void)err;',
                '  (void)ctx; (void)trx; (void)node_key; (void)action; (void)len; (void)err;\n'
                '  if (json[0] == 0) { return SIRIX_INTERNAL; }'),
            'reads an options record': (
                'sirix_handle_t *runtime, sirix_error_t *err) {\n  (void)options; (void)err;',
                'sirix_handle_t *runtime, sirix_error_t *err) {\n  (void)err;\n'
                '  if (options->struct_size == 0) { return SIRIX_INTERNAL; }'),
            'starts a thread': (
                '#include <stddef.h>\n',
                '#include <stddef.h>\n#include <pthread.h>\n#include <unistd.h>\n'
                'static void *idle(void *unused) { (void)unused; for (;;) { pause(); } return NULL; }\n'
                '__attribute__((constructor)) static void spawn(void) {\n'
                '  pthread_t thread; (void)pthread_create(&thread, NULL, idle, NULL);\n}\n'),
            'executes a program': (
                '#include <stddef.h>\n',
                '#include <stddef.h>\n#include <stdlib.h>\n'
                '__attribute__((constructor)) static void spawn(void) { if (system("/bin/true")) { } }\n'),
        }
        for name, (old, new) in cases.items():
            with self.subTest(name):
                build = self.build(facade=mutate(FACADE.read_text(), old, new))
                self.assertNotEqual([], build.clients())


class LoaderTest(Fixtures):
    """NATIVE-507: every inventory symbol resolves, no internal name does, nothing else runs."""

    def test_a_missing_symbol_fails_both_clients(self):
        problems = self.build(exports=INVENTORY[:-1]).clients()
        self.assertEqual(2, len(problems), problems)
        self.assertEqual(f'dlopen client exited 1: FAIL dlsym: {INVENTORY[-1]}', problems[0])
        self.assertIn('linked client does not link against the binary', problems[1])
        self.assertIn(INVENTORY[-1], problems[1])

    def test_a_resolvable_internal_symbol_fails_the_dlopen_client(self):
        problems = self.build(exports=[*INVENTORY, 'smoke_core']).clients()
        self.assertEqual(['dlopen client exited 1: FAIL resolvable internal symbol: smoke_core'],
                         problems)

    def test_the_verdict_needs_status_zero_and_the_verdict_line(self):
        trace = '7 execve("/t/client", ["/t/client"], 0x1 /* 1 var */) = 0\n'
        ok = 'client=dlopen pass\n'
        self.assertEqual([], list(checker.client_verdict('dlopen', 0, ok, trace, '/t/client')))
        for status, stdout in ((1, ok), (0, ''), (0, 'client=linked pass\n'),
                               (0, 'client=dlopen fail (1)\n'), (-11, ok)):
            with self.subTest(status=status, stdout=stdout):
                self.assertNotEqual([], list(checker.client_verdict('dlopen', status, stdout,
                                                                    trace, '/t/client')))

    def test_another_execution_or_a_jvm_library_in_the_trace_is_rejected(self):
        own = '7 execve("/t/client", ["/t/client"], 0x1 /* 1 var */) = 0\n'
        self.assertEqual([], list(checker.trace_problems(own, '/t/client')))
        cases = {
            'second program': own + '8 execve("/bin/sh", ["sh"], 0x1 /* 1 var */) = 0\n',
            'execveat': own + '8 execveat(3, "", ["x"], 0x1, AT_EMPTY_PATH) = 0\n',
            'failed start': '7 execve("/t/client", ["/t/client"], 0x1) = -1 ENOENT\n',
            'another program': '7 execve("/t/other", ["/t/other"], 0x1) = 0\n',
            'no execution': '',
            'libjvm': own + '7 openat(AT_FDCWD, "/opt/jdk/lib/server/libjvm.so", O_RDONLY) = -1\n',
        }
        for name, trace in cases.items():
            with self.subTest(name):
                self.assertNotEqual([], list(checker.trace_problems(trace, '/t/client')))


class HostPathTest(Fixtures):
    """NATIVE-505: no location of the building host in the binary or its manifest."""

    def test_the_facade_build_carries_no_path_of_its_build_directory(self):
        prefixes = checker.host_prefixes([str(self.root), str(ROOT)])
        self.assertEqual([], list(checker.check_host_paths([self.good.library], prefixes)))

    def test_a_planted_host_path_is_reported_with_its_file(self):
        planted = '/srv/builder/work/sirix/bundles/sirix-core/build/libs/sirix-core.jar'
        # Referenced from an export, so the linker's section collection keeps the string.
        facade = mutate(FACADE.read_text(), '#include <stddef.h>\n',
                        '#include <stddef.h>\n'
                        f'static const char *volatile planted = "jar:file:{planted}";\n')
        facade = mutate(facade, '  return SIRIX_PREVIEW_CAPABILITIES;',
                        "  return SIRIX_PREVIEW_CAPABILITIES + (uint64_t)(planted[0] == 'x');")
        build = self.build(facade=facade)
        manifest = build.directory / 'libsirix-manifest.json'
        manifest.write_text(json.dumps({'note': '/srv/builder/.gradle/caches/x.jar'}))
        prefixes = checker.host_prefixes(['/srv/builder/work/sirix', '/srv/builder'])
        self.assertEqual(
            [f'libsirix.so.0 contains the host path {planted}',
             'libsirix-manifest.json contains the host path /srv/builder/.gradle/caches/x.jar"}'],
            list(checker.check_host_paths([build.library, manifest], prefixes)))
        self.assertEqual([], list(checker.check_host_paths(
            [build.library, manifest], checker.host_prefixes(['/srv/other/work']))))

    def test_a_host_path_at_the_start_of_a_file_is_reported(self):
        directory = self.directory()
        directory.mkdir()
        (directory / 'manifest.json').write_text('/srv/builder/work/sirix/build')
        self.assertEqual(['manifest.json contains the host path /srv/builder/work/sirix/build'],
                         list(checker.check_host_paths(
                             [directory / 'manifest.json'],
                             checker.host_prefixes(['/srv/builder/work/sirix']))))

    PREFIX = '/srv/builder/work/sirix'

    def planted(self, name, content):
        directory = self.directory()
        directory.mkdir()
        (directory / name).write_bytes(content)
        return directory / name

    def found(self, file, *paths):
        return list(checker.check_host_paths([file], checker.host_prefixes(list(paths))))

    def test_a_host_path_inside_an_embedded_gzip_member_is_reported(self):
        """The image embeds its bill of materials as a gzip member; a path in it is still a path."""
        bill = gzip.compress(f'{{"name":"core","evidence":"file:{self.PREFIX}/bundles/core.jar"}}'
                             .encode())
        image = self.planted('image.bin', b'\x7fELF' + b'\x00' * 32 + bill + b'\x00' * 16)
        self.assertEqual([f'image.bin contains the host path {self.PREFIX}/bundles/core.jar"}}'],
                         self.found(image, self.PREFIX))

    def test_a_host_path_written_as_utf16_is_reported(self):
        image = self.planted('image.bin', b'\x00' * 8
                             + f'{self.PREFIX}/build/probe-classes'.encode('utf-16-le')
                             + b'\x00' * 8)
        self.assertEqual([f'image.bin contains the host path {self.PREFIX}/build/probe-classes'],
                         self.found(image, self.PREFIX))

    def test_every_occurrence_of_one_host_path_is_reported(self):
        image = self.planted('image.bin', f'{self.PREFIX}/alpha'.encode() + b'\x00'
                             + f'{self.PREFIX}/beta'.encode() + b'\x00')
        self.assertEqual([f'image.bin contains the host path {self.PREFIX}/alpha',
                          f'image.bin contains the host path {self.PREFIX}/beta'],
                         self.found(image, self.PREFIX))

    def test_a_location_reached_through_a_symbolic_link_is_found_by_its_resolved_form(self):
        directory = self.directory()
        (directory / 'real').mkdir(parents=True)
        (directory / 'link').symlink_to(directory / 'real')
        image = self.planted('image.bin', f'{directory / "real"}/caches/x.jar'.encode())
        self.assertEqual([f'image.bin contains the host path {directory / "real"}/caches/x.jar'],
                         self.found(image, str(directory / 'link')))

    def test_a_clean_file_with_a_gzip_member_and_stray_magic_passes(self):
        bill = gzip.compress(b'{"name":"core","evidence":"jar:file:/opt/cache/core.jar"}')
        image = self.planted('image.bin',
                             b'\x1f\x8b\x08not a member' + bill + b'\x1f\x8b\x08\xff\xfe')
        self.assertEqual([], self.found(image, self.PREFIX, '/srv/builder'))

    def test_a_longer_name_that_begins_with_a_host_path_is_no_match(self):
        image = self.planted('image.bin', f'{self.PREFIX}space/x'.encode())
        self.assertEqual([], self.found(image, self.PREFIX))
        self.assertEqual([f'image.bin contains the host path {self.PREFIX}space/x'],
                         self.found(image, f'{self.PREFIX}space'))

    def test_a_prefix_that_cannot_identify_a_host_is_refused(self):
        for paths in (['relative/path'], ['work/sirix/build'], ['/'], ['/tmp'], ['/srv/'], []):
            with self.subTest(paths=paths):
                with self.assertRaises(checker.CheckError):
                    checker.host_prefixes(paths)
        self.assertEqual(['/srv/runner'], checker.host_prefixes(['/srv/runner/', '/srv/runner']))


class DynamicSectionTest(Fixtures):
    """NATIVE-505: reviewed dependencies only, no run path, text relocation or executable stack."""

    def test_the_facade_build_needs_the_c_library_only(self):
        self.assertEqual([], list(checker.check_dynamic(self.good.library, ['libc.so.6'])))
        self.assertEqual(['libc.so.6'], self.good.facts()['needed'])

    def test_an_unreviewed_or_unneeded_dependency_is_rejected(self):
        extra = self.build(link=['-Wl,--no-as-needed', '-lm'])
        self.assertEqual(['unreviewed dependency: libm.so.6'],
                         list(checker.check_dynamic(extra.library, ['libc.so.6'])))
        self.assertEqual(['reviewed dependency is not needed: libz.so.1'],
                         list(checker.check_dynamic(self.good.library, ['libc.so.6', 'libz.so.1'])))

    def test_a_jdk_library_dependency_is_rejected_even_when_listed(self):
        directory = self.directory()
        directory.mkdir()
        (directory / 'jvm.c').write_text('int JNI_CreateJavaVM(void) { return 0; }\n')
        cc('-fPIC', '-shared', directory / 'jvm.c', '-o', directory / 'libjvm.so',
           '-Wl,-soname,libjvm.so')
        build = self.build(link=['-Wl,--no-as-needed', '-L', str(directory), '-ljvm'])
        self.assertEqual(['depends on a JDK library: libjvm.so'],
                         list(checker.check_dynamic(build.library, ['libc.so.6', 'libjvm.so'])))

    def test_a_run_path_is_rejected_in_both_forms(self):
        for flag, expected in (('-Wl,--enable-new-dtags', "carries DT_RUNPATH ['/opt/sirix']"),
                               ('-Wl,--disable-new-dtags', "carries DT_RPATH ['/opt/sirix']")):
            with self.subTest(flag):
                build = self.build(link=[flag, '-Wl,-rpath,/opt/sirix'])
                self.assertEqual([expected],
                                 list(checker.check_dynamic(build.library, ['libc.so.6'])))

    def test_an_executable_stack_is_rejected(self):
        build = self.build(link=['-z', 'execstack'])
        self.assertEqual(['requests an executable stack'],
                         list(checker.check_dynamic(build.library, ['libc.so.6'])))

    def test_a_binary_without_a_stack_header_is_rejected(self):
        # Without PT_GNU_STACK the loader decides, and on x86-64 it grants an executable stack.
        import struct
        directory = self.directory()
        directory.mkdir()
        content = bytearray(self.good.library.read_bytes())
        offset, = struct.unpack_from('<Q', content, 0x20)
        size, count = struct.unpack_from('<HH', content, 0x36)
        headers = [offset + index * size for index in range(count)]
        stack = [header for header in headers
                 if struct.unpack_from('<I', content, header)[0] == 0x6474e551]
        self.assertEqual(1, len(stack))
        struct.pack_into('<I', content, stack[0], 0)
        (directory / 'libsirix.so.0').write_bytes(bytes(content))
        self.assertEqual(['requests an executable stack'],
                         list(checker.check_dynamic(directory / 'libsirix.so.0', ['libc.so.6'])))

    def test_the_newest_glibc_version_is_compared_numerically(self):
        def records(*versions):
            return [{'version': version} for version in versions]
        self.assertEqual('2.34', checker.newest_glibc(
            records('GLIBC_2.2.5', 'GLIBC_2.34', 'GLIBC_2.4', 'ZLIB_1.2.9', '', 'GLIBC_PRIVATE')))
        self.assertEqual('2.17', checker.newest_glibc(records('GLIBC_2.17', 'GLIBC_2.2.5')))
        self.assertIsNone(checker.newest_glibc(records('', 'ZLIB_1.2.9')))
        _, undefined = checker.dynamic_symbols(self.good.library)
        self.assertEqual({'GLIBC_2.2.5'},
                         {record['version'] for record in undefined if record['version']})
        self.assertEqual('2.2.5', self.good.facts()['glibc'])

    def test_text_relocations_are_rejected(self):
        directory = self.directory()
        directory.mkdir()
        (directory / 'text.c').write_text('int sirix_value = 1;\nint *sirix_address(void) '
                                          '{ return &sirix_value; }\n')
        cc('-fno-pic', '-mcmodel=large', '-c', directory / 'text.c', '-o', directory / 'text.o')
        cc('-shared', '-z', 'notext', directory / 'text.o', '-o', directory / 'libsirix.so.0')
        self.assertIn('carries text relocations',
                      list(checker.check_dynamic(directory / 'libsirix.so.0', ['libc.so.6'])))


class DependencyFixtures(Fixtures):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.jars = cls.root / 'jars'
        cls.jars.mkdir()

    def jar(self, name, members=None):
        path = self.directory()
        path.mkdir()
        path = path / name
        with zipfile.ZipFile(path, 'w') as archive:
            for member, content in (members or {'x/A.class': name}).items():
                archive.writestr(member, content)
        return path

    def dependencies(self):
        resources = self.directory()
        (resources / 'META-INF').mkdir(parents=True)
        (resources / 'META-INF/a.properties').write_text('a')
        return [
            {'path': str(resources), 'coordinates': None},
            {'path': str(self.jar('sirix-core-1.0.0.jar')), 'coordinates': 'io.sirix:sirix-core:1.0.0'},
            {'path': str(self.jar('brackit-1.0-alpha10-SNAPSHOT.jar')),
             'coordinates': 'io.sirix:brackit:1.0-alpha10-SNAPSHOT'},
        ]


class DependenciesTest(DependencyFixtures):
    """NATIVE-503: every classpath artifact hashed and a SNAPSHOT marked."""

    def test_records_name_coordinates_hash_and_snapshot_status_in_classpath_order(self):
        dependencies = self.dependencies()
        records = checker.dependency_records(dependencies)
        self.assertEqual([Path(entry['path']).name for entry in dependencies],
                         [record['name'] for record in records])
        self.assertEqual([None, 'io.sirix:sirix-core:1.0.0', 'io.sirix:brackit:1.0-alpha10-SNAPSHOT'],
                         [record['coordinates'] for record in records])
        self.assertEqual([False, False, True], [record['snapshot'] for record in records])
        import hashlib
        self.assertEqual(hashlib.sha256(Path(dependencies[1]['path']).read_bytes()).hexdigest(),
                         records[1]['sha256'])
        self.assertEqual([], list(checker.check_dependencies(records, dependencies)))

    def test_a_directory_hash_covers_member_names_and_contents(self):
        dependencies = self.dependencies()
        directory = Path(dependencies[0]['path'])
        before = checker.sha256_of(directory)
        (directory / 'META-INF/a.properties').write_text('b')
        changed = checker.sha256_of(directory)
        (directory / 'META-INF/a.properties').rename(directory / 'META-INF/b.properties')
        renamed = checker.sha256_of(directory)
        self.assertEqual(3, len({before, changed, renamed}))

    def test_an_artifact_changed_after_the_manifest_is_rejected(self):
        dependencies = self.dependencies()
        records = checker.dependency_records(dependencies)
        Path(dependencies[1]['path']).write_bytes(b'rebuilt')
        self.assertEqual(['dependency record of sirix-core-1.0.0.jar differs from the classpath artifact'],
                         list(checker.check_dependencies(records, dependencies)))

    def test_missing_extra_and_reordered_records_are_rejected(self):
        dependencies = self.dependencies()
        records = checker.dependency_records(dependencies)
        extra = dict(records[1], name='logback-classic-1.5.34.jar')
        for name, mutated in (('missing', records[:-1]), ('extra', [*records, extra]),
                              ('reordered', [records[1], records[0], records[2]]),
                              ('unmarked snapshot', [*records[:2], dict(records[2], snapshot=False)]),
                              ('duplicate', [*records, records[0]])):
            with self.subTest(name):
                self.assertNotEqual([], list(checker.check_dependencies(mutated, dependencies)))

    def test_a_build_records_a_snapshot_artifact_and_marks_it(self):
        dependencies = self.dependencies()
        output = self.directory()
        output.mkdir()
        manifest = checker.write_manifest(self.good.library, BUILD_OUTPUT, dependencies,
                                          output / 'manifest.json')
        records = manifest['dependencies']
        self.assertEqual([False, False, True], [record['snapshot'] for record in records])
        self.assertEqual(['brackit-1.0-alpha10-SNAPSHOT.jar'],
                         [record['name'] for record in records if record['snapshot']])
        self.assertEqual([], list(checker.check_dependencies(records, dependencies)))
        unmarked = [*records[:2], dict(records[2], snapshot=False)]
        self.assertEqual(['dependency record of brackit-1.0-alpha10-SNAPSHOT.jar misstates its '
                          'SNAPSHOT status'], list(checker.record_problems(unmarked)))
        self.assertEqual(['dependency record of brackit-1.0-alpha10-SNAPSHOT.jar differs from the '
                          'classpath artifact'],
                         list(checker.check_dependencies(unmarked, dependencies)))


class ManifestTest(DependencyFixtures):
    """NATIVE-506: schema 1, complete sections, binary facts recomputed from the file."""

    def manifest(self):
        output = self.directory()
        output.mkdir()
        return checker.write_manifest(self.good.library, BUILD_OUTPUT, self.dependencies(),
                                      output / 'libsirix-manifest.json')

    def test_the_written_manifest_states_the_binary_and_the_build(self):
        manifest = self.manifest()
        self.assertEqual([], list(checker.check_manifest(manifest, self.good.library)))
        artifact = manifest['artifact']
        self.assertEqual(self.good.library.stat().st_size, artifact['bytes'])
        self.assertEqual(checker.sha256_of(self.good.library), artifact['sha256'])
        self.assertEqual(('libsirix.so.0', 'libsirix.so.0', ['libc.so.6'], sorted(INVENTORY), 1, 0),
                         (artifact['file'], artifact['soname'], artifact['needed'],
                          artifact['exports'], artifact['abiVersion'], artifact['capabilities']))
        self.assertRegex(artifact['glibc'], r'^\d+\.\d+(\.\d+)?$')
        self.assertEqual({'graalvm': 'Oracle GraalVM 25.6.5.1+4.1', 'java': '25.0.5.1',
                          'cCompiler': 'link-driver.sh (linux, x86_64, 13.3.0)',
                          'cpuTarget': 'x86-64-v3', 'optimization': '2',
                          'garbageCollector': 'Serial GC'}, manifest['toolchain'])
        self.assertEqual({'codeAreaBytes': 30, 'imageHeapBytes': 20, 'totalBytes': 60},
                         manifest['image'])
        self.assertEqual({'wallSeconds': 247.5, 'peakRssBytes': 3856318464}, manifest['build'])

    def test_the_written_file_is_the_returned_manifest(self):
        output = self.directory()
        output.mkdir()
        manifest = checker.write_manifest(self.good.library, BUILD_OUTPUT, self.dependencies(),
                                          output / 'm.json')
        self.assertEqual(manifest, json.loads((output / 'm.json').read_text()))
        self.assertTrue((output / 'm.json').read_text().endswith('}\n'))

    def test_a_value_that_differs_from_the_file_is_rejected(self):
        for key, value in (('bytes', 1), ('sha256', '0' * 64), ('soname', 'libsirix.so.1'),
                           ('needed', ['libc.so.6', 'libz.so.1']), ('exports', INVENTORY[:-1]),
                           ('glibc', '9.9'), ('abiVersion', 65536), ('capabilities', 255),
                           ('file', 'libsirix.so.1'), ('bytes', str(self.good.library.stat().st_size)),
                           ('abiVersion', True), ('capabilities', 0.0),
                           ('bytes', float(self.good.library.stat().st_size))):
            with self.subTest(key=key, value=value):
                manifest = self.manifest()
                manifest['artifact'][key] = value
                problems = list(checker.check_manifest(manifest, self.good.library))
                self.assertEqual(1, len(problems), problems)
                self.assertIn(f'manifest states {key} ', problems[0])

    def test_a_missing_or_unknown_section_or_field_is_rejected(self):
        def drop(section, key):
            def apply(manifest):
                del manifest[section][key]
            return apply
        cases = {
            'no artifact': lambda m: m.pop('artifact'),
            'unknown section': lambda m: m.update(host='x'),
            'no size': drop('artifact', 'bytes'),
            'no dependencies of the binary': drop('artifact', 'needed'),
            'no cpu target': drop('toolchain', 'cpuTarget'),
            'no peak rss': drop('build', 'peakRssBytes'),
            'no build time': drop('build', 'wallSeconds'),
            'no image heap': drop('image', 'imageHeapBytes'),
            'unknown field': lambda m: m['artifact'].update(path='/x'),
            'schema 2': lambda m: m.update(schema=2),
            'schema true': lambda m: m.update(schema=True),
            'no dependency': lambda m: m.update(dependencies=[]),
            'dependencies not a list': lambda m: m.update(dependencies={}),
            'dependencies null': lambda m: m.update(dependencies=None),
            'dependencies a number': lambda m: m.update(dependencies=3),
            'toolchain a list': lambda m: m.update(toolchain=[]),
            'toolchain a string': lambda m: m.update(toolchain='graalvm'),
            'artifact a number': lambda m: m.update(artifact=7),
            'build null': lambda m: m.update(build=None),
            'image a string': lambda m: m.update(image='x'),
            'schema a mapping': lambda m: m.update(schema={}),
            'malformed dependency': lambda m: m['dependencies'][0].pop('sha256'),
            'dependency without hash': lambda m: m['dependencies'][0].update(sha256='abc'),
            'unmarked snapshot': lambda m: m['dependencies'][2].update(snapshot=False),
            'marked release': lambda m: m['dependencies'][1].update(snapshot=True),
            'zero build time': lambda m: m['build'].update(wallSeconds=0),
            'negative peak rss': lambda m: m['build'].update(peakRssBytes=-1),
            'textual peak rss': lambda m: m['build'].update(peakRssBytes='3 GiB'),
            'zero code area': lambda m: m['image'].update(codeAreaBytes=0),
            'fractional heap': lambda m: m['image'].update(imageHeapBytes=1.5),
        }
        for name, apply in cases.items():
            with self.subTest(name):
                manifest = self.manifest()
                apply(manifest)
                self.assertNotEqual([], list(checker.check_manifest(manifest, self.good.library)))
        self.assertNotEqual([], list(checker.check_manifest([], self.good.library)))

    def test_incomplete_build_output_cannot_be_written(self):
        for path in (('general_info', 'graalvm_version'), ('general_info', 'graal_compiler'),
                     ('image_details', 'total_bytes'), ('resource_usage', 'memory'),
                     ('resource_usage', 'total_secs')):
            with self.subTest(path=path):
                output = json.loads(json.dumps(BUILD_OUTPUT))
                del output[path[0]][path[1]]
                with self.assertRaises(checker.CheckError):
                    checker.build_facts(output)

    def test_the_summary_reports_size_dependencies_time_and_memory(self):
        text = checker.summary(self.manifest())
        size = self.good.library.stat().st_size
        self.assertIn(f'| Size | {size} bytes ({size / 1048576:.2f} MiB) |', text)
        self.assertIn('| Dependencies | `libc.so.6` |', text)
        self.assertIn('| Build time | 248 s |', text)
        self.assertIn('| Builder peak RSS | 3.59 GiB |', text)
        self.assertIn('(SNAPSHOT: brackit-1.0-alpha10-SNAPSHOT.jar)', text)
        self.assertIn('| ABI version / capabilities | 0x00000001 / 0 |', text)


class ToolchainTest(Fixtures):
    """NATIVE-503: one GraalVM pin for every workflow, and the explicit portable CPU target."""

    STEP = ('    steps:\n      - uses: actions/checkout@v4\n'
            '      - uses: graalvm/setup-graalvm@60e7 # v1\n        with:\n'
            '          # rationale\n          version: {version}\n          java-version: \'25\'\n'
            '      - name: next\n        run: echo version: 1.2.3\n')

    def workflows(self, **files):
        directory = self.directory()
        directory.mkdir()
        for name, content in files.items():
            (directory / f'{name}.yml').write_text(content)
        return directory

    def test_every_setup_step_of_the_repository_names_one_version(self):
        self.assertRegex(checker.toolchain_pin(ROOT / '.github/workflows'), r'^\d+(\.\d+)+$')

    def test_equal_literals_and_a_step_that_reads_the_pin_agree(self):
        named = ('      - name: GraalVM\n        uses: graalvm/setup-graalvm@60e7\n        with:\n'
                 '          version: "25.6.5.1"\n')
        reading = self.STEP.format(version='${{ steps.pin.outputs.version }}')
        self.assertEqual('25.6.5.1', checker.toolchain_pin(self.workflows(
            a=self.STEP.format(version="'25.6.5.1'"), b=named, c=reading)))

    def test_disagreeing_missing_or_only_derived_versions_are_refused(self):
        unversioned = ('      - uses: graalvm/setup-graalvm@60e7\n        with:\n'
                       '          java-version: \'25\'\n      - name: next\n        run: |\n'
                       '          version: 25.6.5.1\n')
        cases = {
            'disagree': dict(a=self.STEP.format(version="'25.6.5.1'"),
                             b=self.STEP.format(version="'25.0.3'")),
            'no version': dict(a=self.STEP.format(version="'25.6.5.1'"), b=unversioned),
            'derived only': dict(a=self.STEP.format(version='${{ steps.pin.outputs.version }}')),
            'no setup step': dict(a='    steps:\n      - uses: actions/checkout@v4\n'),
        }
        causes = {'disagree': 'pin different GraalVM versions', 'no version': 'names no version',
                  'derived only': 'names a literal version', 'no setup step': 'names a literal version'}
        for name, files in cases.items():
            with self.subTest(name):
                with self.assertRaisesRegex(checker.CheckError, causes[name]):
                    checker.toolchain_pin(self.workflows(**files))

    def toolchain(self, **changes):
        return dict({'graalvm': 'Oracle GraalVM 25.6.5.1+4.1', 'cpuTarget': 'x86-64-v3'}, **changes)

    def test_the_module_declares_the_portable_cpu_target_and_the_pinned_builder_passes(self):
        self.assertEqual([], list(checker.check_toolchain(self.toolchain(), '25.6.5.1', PROPERTIES)))
        self.assertIn('--shared', checker.native_image_arguments(PROPERTIES).split())

    def test_another_builder_version_is_rejected(self):
        for builder in ('Oracle GraalVM 25.0.3+9.1', 'Oracle GraalVM 25.6.5.10+1',
                        'Oracle GraalVM 125.6.5.1', 'Oracle GraalVM 25.6.5.1.2+1', '25.6.5', None):
            with self.subTest(builder):
                problems = list(checker.check_toolchain(self.toolchain(graalvm=builder),
                                                        '25.6.5.1', PROPERTIES))
                self.assertEqual(1, len(problems), problems)
                self.assertIn('the pinned GraalVM is 25.6.5.1', problems[0])

    def test_a_native_or_implicit_cpu_target_is_rejected(self):
        self.assertEqual(["CPU target is 'native', required x86-64-v3"],
                         list(checker.check_toolchain(self.toolchain(cpuTarget='native'),
                                                      '25.6.5.1', PROPERTIES)))
        directory = self.directory()
        directory.mkdir()
        cases = {
            'implicit': 'Args = --shared \\\n  -H:CPUFeatures=CLMUL\n',
            'native': 'Args = -march=native -H:CPUFeatures=CLMUL\n',
            'two': 'Args = -march=x86-64-v3 -H:CPUFeatures=CLMUL \\\n  -march=native\n',
            'commented': '# -march=x86-64-v3\nArgs = -H:CPUFeatures=CLMUL\n',
        }
        for name, content in cases.items():
            with self.subTest(name):
                properties = directory / f'{name}.properties'
                properties.write_text(content)
                problems = list(checker.check_toolchain(self.toolchain(), '25.6.5.1', properties))
                self.assertEqual(1, len(problems), problems)
                self.assertIn('declares CPU targets', problems[0])

    def test_a_target_without_the_crc32c_instruction_is_rejected(self):
        directory = self.directory()
        directory.mkdir()
        cases = {
            'lost': 'Args = -march=x86-64-v3\n',
            'another feature': 'Args = -march=x86-64-v3 -H:CPUFeatures=AES\n',
            'commented': '# -H:CPUFeatures=CLMUL\nArgs = -march=x86-64-v3\n',
        }
        for name, content in cases.items():
            with self.subTest(name):
                properties = directory / 'native-image.properties'
                properties.write_text(content)
                problem, = checker.check_toolchain(self.toolchain(), '25.6.5.1', properties)
                self.assertIn('declares CPU features', problem)


class InputsTest(DependencyFixtures):
    """NATIVE-502: core and query only, no logging backend, the reviewed metadata inventory."""

    def classpath(self):
        module = self.directory()
        owned = module / 'META-INF/native-image/io.sirix/sirix-native'
        owned.mkdir(parents=True)
        (owned / 'native-image.properties').write_text('Args = --shared\n')
        core = self.jar('sirix-core-1.0.0.jar', {
            'META-INF/native-image/io.sirix/sirix-core/reachability-metadata.json': '{}',
            'io/sirix/A.class': 'a'})
        nop = self.jar('slf4j-nop-2.0.18.jar', {
            checker.PROVIDER_SERVICE: '# provider\norg.slf4j.nop.NOPServiceProvider\n'})
        return [str(module), str(core), str(nop)]

    INVENTORY = ['io.sirix/sirix-native', 'io.sirix/sirix-core']

    def test_core_with_the_no_op_logger_and_the_reviewed_metadata_passes(self):
        self.assertEqual([], list(checker.check_inputs(self.classpath(), self.INVENTORY)))

    def test_a_foreign_module_is_rejected_as_a_jar_and_as_a_class_directory(self):
        for module in checker.FORBIDDEN_MODULES:
            with self.subTest(module):
                jar = self.jar(f'{module}-1.0.0.jar')
                self.assertEqual([f'classpath contains the {module} module: {module}-1.0.0.jar'],
                                 list(checker.check_inputs([*self.classpath(), str(jar)],
                                                           self.INVENTORY)))
        classes = self.directory() / 'bundles/sirix-rest-api/build/classes/kotlin/main'
        classes.mkdir(parents=True)
        self.assertEqual(['classpath contains the sirix-rest-api module: main'],
                         list(checker.check_inputs([*self.classpath(), str(classes)],
                                                   self.INVENTORY)))
        examples = self.directory() / 'bundles/sirix-examples/build/classes/java/main'
        examples.mkdir(parents=True)
        self.assertEqual(['classpath contains the sirix-examples module: main'],
                         list(checker.check_inputs([*self.classpath(), str(examples)],
                                                   self.INVENTORY)))
        self.assertEqual({'sirix-rest-api', 'sirix-kotlin-cli', 'sirix-kotlin-api', 'sirix-mcp',
                          'sirix-benchmarks', 'sirix-example', 'sirix-examples'},
                         set(checker.FORBIDDEN_MODULES))

    def test_a_logging_backend_is_rejected(self):
        logback = self.jar('logback-classic-1.5.34.jar', {
            checker.PROVIDER_SERVICE: 'ch.qos.logback.classic.spi.LogbackServiceProvider\n'})
        self.assertEqual(['classpath contains the logging backend '
                          'ch.qos.logback.classic.spi.LogbackServiceProvider: '
                          'logback-classic-1.5.34.jar'],
                         list(checker.check_inputs([*self.classpath(), str(logback)],
                                                   self.INVENTORY)))

    def test_unreviewed_and_absent_metadata_directories_are_rejected(self):
        rest = self.jar('some-library-1.0.jar', {
            'META-INF/native-image/io.sirix/rest-api/reflect-config.json': '[]'})
        self.assertEqual(['image consumes unreviewed reachability metadata: io.sirix/rest-api'],
                         list(checker.check_inputs([*self.classpath(), str(rest)], self.INVENTORY)))
        self.assertEqual(['reviewed reachability metadata is not on the classpath: io.sirix/query'],
                         list(checker.check_inputs(self.classpath(),
                                                   [*self.INVENTORY, 'io.sirix/query'])))

    def test_a_metadata_directory_is_named_by_group_and_artifact_or_its_shallower_form(self):
        nested = self.jar('netty-common-4.2.jar', {
            'META-INF/native-image/io.netty/netty-common/generated/handlers/reflect-config.json':
                '[]',
            'META-INF/native-image/io.netty/netty-common/native-image.properties': 'Args =',
            'META-INF/other/native-image/x/y/z.json': '{}'})
        self.assertEqual(['io.netty/netty-common'], checker.metadata_directories([str(nested)]))
        shallow = self.jar('legacy-1.0.jar', {
            'META-INF/native-image/legacy/reflect-config.json': '[]',
            'META-INF/native-image/native-image.properties': 'Args ='})
        self.assertEqual(['.:legacy', 'legacy'], checker.metadata_directories([str(shallow)]))
        other = self.jar('brackit-1.0-alpha10-SNAPSHOT.jar', {
            'META-INF/native-image/reflect-config.json': '[]'})
        self.assertEqual(['.:brackit', '.:legacy', 'legacy'],
                         checker.metadata_directories([str(shallow), str(other)]))
        self.assertEqual(['image consumes unreviewed reachability metadata: .:legacy',
                          'image consumes unreviewed reachability metadata: legacy'],
                         list(checker.check_inputs([*self.classpath(), str(shallow)],
                                                   self.INVENTORY)))

    def test_an_entry_that_cannot_be_read_stops_the_check(self):
        broken = self.directory()
        broken.mkdir()
        (broken / 'broken.jar').write_text('not a jar')
        for entry in (broken / 'absent.jar', broken / 'broken.jar'):
            with self.subTest(entry.name):
                with self.assertRaises(checker.CheckError):
                    list(checker.check_inputs([str(entry)], []))

    def test_the_reviewed_inventory_names_no_rest_or_cli_metadata(self):
        reviewed = checker.read_list(ROOT / 'bundles/sirix-native/native-image-metadata.txt')
        self.assertIn('io.sirix/sirix-native', reviewed)
        self.assertEqual([], [entry for entry in reviewed
                              if entry.startswith('io.sirix/') and entry.split('/')[1] in
                              ('rest-api', 'kotlin-cli', 'kotlin-api', 'mcp')])

    def test_a_reviewed_list_ignores_comments_and_refuses_duplicates(self):
        directory = self.directory()
        directory.mkdir()
        (directory / 'list.txt').write_text('# header\n\nlibc.so.6  # C library\nlibm.so.6\n')
        self.assertEqual(['libc.so.6', 'libm.so.6'], checker.read_list(directory / 'list.txt'))
        (directory / 'list.txt').write_text('libc.so.6\nlibc.so.6\n')
        with self.assertRaises(checker.CheckError):
            checker.read_list(directory / 'list.txt')


class ProbeEvidenceTest(Fixtures):
    """NATIVE-507: the engine flows of the probe link, judged from status, output and trace."""

    TRACE = '9 execve("/t/probe-smoke", ["/t/probe-smoke", "/t/db"], 0x1 /* 1 var */) = 0\n'

    def verdict(self, status=0, stdout=PROBE_STDOUT, trace=TRACE):
        return list(checker.probe_verdict(status, stdout, trace, '/t/probe-smoke'))

    def test_the_complete_observation_passes(self):
        self.assertEqual([], self.verdict())

    def test_each_missing_or_different_observation_is_rejected(self):
        for line in ('core_answer=42', 'query_answer=42', 'libjvm_loaded=0', 'snapshot_shutdown=0',
                     'teardown_result=0', 'cache_shape=0 passed', 'cache_shape=15 passed'):
            with self.subTest(missing=line):
                self.assertEqual([f'engine probe did not {"pass cache shape " + line.split("=")[1].split()[0] if line.startswith("cache") else "report " + line}'],
                                 self.verdict(stdout=PROBE_STDOUT.replace(line + '\n', '')))
        for old, new in (('core_answer=42', 'core_answer=-1'), ('query_answer=42', 'query_answer=4'),
                         ('libjvm_loaded=0', 'libjvm_loaded=1'),
                         ('snapshot_shutdown=0', 'snapshot_shutdown=-1'),
                         ('teardown_result=0', 'teardown_result=1'),
                         ('core_answer=42', 'core_answer=420')):
            with self.subTest(changed=new):
                self.assertNotEqual([], self.verdict(stdout=PROBE_STDOUT.replace(old, new)))

    def test_a_failing_status_or_a_foreign_trace_is_rejected(self):
        for status in (1, 92, 137, -9):
            with self.subTest(status=status):
                self.assertEqual([f'engine probe exited {status}'], self.verdict(status=status))
        self.assertNotEqual([], self.verdict(trace=self.TRACE + '9 execve("/usr/bin/java", [], 0x1) = 0\n'))
        self.assertNotEqual([], self.verdict(
            trace=self.TRACE + '9 openat(AT_FDCWD, "/jdk/lib/server/libjvm.so", O_RDONLY) = 3\n'))

    def test_the_probe_link_of_the_fixture_runs_the_real_smoke_caller(self):
        self.assertEqual([], self.good.probe_run())

    def test_an_engine_that_answers_wrongly_fails_the_real_smoke_caller(self):
        for define, expected in ((('CORE', '41'), 'engine probe did not report core_answer=42'),
                                 (('TEARDOWN', '1'), 'engine probe did not report teardown_result=0'),
                                 (('SHAPES', '15'), 'engine probe did not pass cache shape 15')):
            with self.subTest(define=define):
                self.assertIn(expected, self.build(engine_defines=[define]).probe_run())


class CommandLineTest(DependencyFixtures):
    """The verify command over a complete fixture build, and its exit statuses."""

    def arrange(self, build):
        base = self.directory()
        base.mkdir()
        dependencies = self.dependencies()
        (base / 'dependencies.json').write_text(json.dumps(dependencies))
        (base / 'build-output.json').write_text(json.dumps(BUILD_OUTPUT))
        (base / 'needed.txt').write_text('libc.so.6\n')
        (base / 'metadata.txt').write_text('# none\n')
        workflows = base / 'workflows'
        workflows.mkdir()
        (workflows / 'ci.yml').write_text(ToolchainTest.STEP.format(version="'25.6.5.1'"))
        manifest = base / 'libsirix-manifest.json'
        code = checker.main(['manifest', '--library', str(build.library), '--build-output',
                             str(base / 'build-output.json'), '--dependencies',
                             str(base / 'dependencies.json'), '--output', str(manifest)])
        self.assertEqual(0, code)
        arguments = ['verify', '--library', str(build.library), '--manifest', str(manifest),
                     '--dependencies', str(base / 'dependencies.json'),
                     '--host-path', str(self.root),
                     '--host-path', str(ROOT), '--output-dir', str(base / 'verify'),
                     '--probe-directory', str(build.probe), '--link-log', str(build.log),
                     '--needed', str(base / 'needed.txt'), '--metadata-inventory',
                     str(base / 'metadata.txt'), '--workflows', str(workflows),
                     '--summary', str(base / 'summary.md')]
        return base, arguments

    def run_checker(self, arguments, path=None):
        environment = dict(os.environ, PATH=path) if path else None
        result = subprocess.run([sys.executable, str(HERE / 'check_library.py'), *arguments],
                                capture_output=True, text=True, env=environment)
        return result.returncode, result.stdout, result.stderr

    @staticmethod
    def with_option(arguments, option, value):
        """The command line with the option set to the value, replaced or appended."""
        if option not in arguments:
            return [*arguments, option, value]
        replaced = list(arguments)
        replaced[replaced.index(option) + 1] = value
        return replaced

    def path_without(self, tool):
        """A PATH that holds every program of the real one but the named tool."""
        shim = self.directory()
        shim.mkdir()
        linked = {tool}
        for directory in os.environ.get('PATH', '').split(os.pathsep):
            if not directory or not Path(directory).is_dir():
                continue
            for entry in Path(directory).iterdir():
                if entry.name not in linked:
                    linked.add(entry.name)
                    (shim / entry.name).symlink_to(entry)
        self.assertIsNone(shutil.which(tool, path=str(shim)))
        self.assertIsNotNone(shutil.which('readelf', path=str(shim)))
        return str(shim)

    def test_a_conforming_build_passes_every_check_and_writes_the_summary(self):
        base, arguments = self.arrange(self.good)
        status, stdout, stderr = self.run_checker(arguments)
        self.assertEqual((0, ''), (status, stderr), stdout)
        self.assertEqual(
            ['PASS NATIVE-502 build inputs', 'PASS NATIVE-503 toolchain',
             'PASS NATIVE-503 processor features', 'PASS NATIVE-503 dependency records',
             'PASS NATIVE-504 exported symbols',
             'PASS NATIVE-504 preview identity', 'PASS NATIVE-505 host paths',
             'PASS NATIVE-505 dynamic section', 'PASS NATIVE-506 manifest',
             'PASS NATIVE-504/507 loader clients', 'PASS NATIVE-507 engine probe',
             'PASS: NativeLibraryArtifact'], stdout.splitlines())
        self.assertIn('### libsirix shared library', (base / 'summary.md').read_text())

    def test_a_violation_exits_one_names_its_requirement_and_writes_no_summary(self):
        build = self.build(exports=[*INVENTORY, 'smoke_core'], engine_defines=[('CORE', '41')])
        base, arguments = self.arrange(build)
        status, stdout, _ = self.run_checker(arguments)
        self.assertEqual(1, status)
        self.assertIn('FAIL NATIVE-504 exported symbols: unexpected export: smoke_core', stdout)
        self.assertIn('FAIL NATIVE-507 engine probe: engine probe did not report core_answer=42',
                      stdout)
        self.assertIn('PASS NATIVE-505 dynamic section', stdout)
        self.assertNotIn('PASS: NativeLibraryArtifact', stdout)
        self.assertFalse((base / 'summary.md').exists())

    def test_a_library_without_the_crc32c_instruction_fails(self):
        """NATIVE-503: the built image decides, although the properties name the option."""
        _, arguments = self.arrange(self.build(engine_defines=[('FEATURES', '""')]))
        status, stdout, _ = self.run_checker(arguments)
        self.assertEqual(1, status, stdout)
        self.assertIn('FAIL NATIVE-503 processor features: libsirix.so.0 is compiled without CLMUL', stdout)
        self.assertIn('PASS NATIVE-503 toolchain', stdout)

    def test_a_forbidden_dependency_record_fails_the_build_input_check(self):
        """NATIVE-502: no record of the image classpath names a REST, CLI or example module."""
        base, arguments = self.arrange(self.good)
        planted = base / 'with-rest-api.json'
        planted.write_text(json.dumps([*self.dependencies(), {
            'path': str(self.jar('sirix-rest-api-1.0.0.jar')),
            'coordinates': 'io.sirix:sirix-rest-api:1.0.0'}]))
        status, stdout, _ = self.run_checker(
            self.with_option(arguments, '--dependencies', str(planted)))
        self.assertEqual(1, status, stdout)
        self.assertIn('FAIL NATIVE-502 build inputs: classpath contains the sirix-rest-api '
                      'module: sirix-rest-api-1.0.0.jar', stdout)
        self.assertNotIn('PASS: NativeLibraryArtifact', stdout)

    def test_graalvms_own_link_is_rejected_as_the_published_binary(self):
        base, arguments = self.arrange(self.good)
        arguments[arguments.index('--library') + 1] = str(self.good.probe / 'libsirix_smoke.so')
        status, stdout, _ = self.run_checker(arguments)
        self.assertEqual(1, status)
        self.assertIn('FAIL NATIVE-504 exported symbols: unexpected export: graal_create_isolate',
                      stdout)
        self.assertIn('FAIL NATIVE-504 preview identity: SONAME is None', stdout)

    def test_a_check_that_cannot_run_exits_two(self):
        base, arguments = self.arrange(self.good)
        missing = str(base / 'absent.txt')
        cases = {
            'unreadable manifest': [str(base / 'absent.json') if argument.endswith(
                'libsirix-manifest.json') else argument for argument in arguments],
            'short host path': [*arguments, '--host-path', '/tmp'],
            'unreadable symbol inventory': [*arguments, '--symbols', missing],
            'unreadable needed list': [*arguments, '--needed', missing],
            'unreadable metadata inventory': [*arguments, '--metadata-inventory', missing],
            'unreadable dependencies': self.with_option(arguments, '--dependencies', missing),
            'unreadable properties': [*arguments, '--properties', missing],
            'unreadable link log': self.with_option(arguments, '--link-log', missing),
        }
        for name, mutated in cases.items():
            with self.subTest(name):
                status, stdout, stderr = self.run_checker(mutated)
                self.assertEqual(2, status, stdout + stderr)
                self.assertIn('check_library:', stderr)

    def test_a_missing_trace_tool_cannot_run_the_check_and_is_not_a_violation(self):
        base, arguments = self.arrange(self.good)
        for tool in ('strace', 'timeout'):
            with self.subTest(tool=tool):
                status, stdout, stderr = self.run_checker(arguments, self.path_without(tool))
                self.assertEqual(2, status, stdout + stderr)
                self.assertIn(f'check_library: missing tool: {tool}', stderr)
                self.assertEqual([], [line for line in stdout.splitlines()
                                      if line.startswith('FAIL')])
                self.assertFalse((base / 'summary.md').exists())

    def path_with_stand_in(self, tool, program):
        """A PATH whose named tool is the given stand-in program."""
        shim = Path(self.path_without(tool))
        (shim / tool).write_text(program)
        (shim / tool).chmod(0o755)
        return str(shim)

    # Like strace on a host without CAP_SYS_PTRACE or with kernel.yama.ptrace_scope=2: the
    # output file is created, the diagnostic goes to stderr, nothing is traced.
    DENIED_STRACE = ('#!/bin/sh\n'
                     'while [ $# -gt 0 ]; do\n'
                     '  if [ "$1" = -o ]; then : >"$2"; fi\n'
                     '  shift\n'
                     'done\n'
                     '%s'
                     'exit 1\n')

    def test_a_trace_tool_that_cannot_trace_is_not_a_violation(self):
        base, arguments = self.arrange(self.good)
        cases = {
            'Operation not permitted': self.DENIED_STRACE % (
                'echo "strace: ptrace(PTRACE_SEIZE, 1, 0, 0x0): Operation not permitted" >&2\n'),
            'no trace was written': self.DENIED_STRACE % '',
        }
        for reason, program in cases.items():
            with self.subTest(reason):
                status, stdout, stderr = self.run_checker(
                    arguments, self.path_with_stand_in('strace', program))
                self.assertCouldNotRun(status, stdout, stderr, reason)
                self.assertIn('strace cannot trace', stderr)
                self.assertFalse((base / 'summary.md').exists())

    def test_a_verify_without_the_probe_options_is_a_usage_error(self):
        base, arguments = self.arrange(self.good)
        for option in ('--probe-directory', '--link-log'):
            with self.subTest(option):
                position = arguments.index(option)
                status, stdout, stderr = self.run_checker(
                    [*arguments[:position], *arguments[position + 2:]])
                self.assertEqual(2, status, stdout + stderr)
                self.assertIn(f'the following arguments are required: {option}', stderr)
                self.assertNotIn('PASS: NativeLibraryArtifact', stdout)
                self.assertFalse((base / 'summary.md').exists())

    def test_a_manifest_section_of_the_wrong_type_is_a_violation_not_a_traceback(self):
        base, arguments = self.arrange(self.good)
        path = base / 'libsirix-manifest.json'
        written = json.loads(path.read_text())
        for section, value in (('toolchain', []), ('dependencies', None)):
            with self.subTest(section=section, value=value):
                path.write_text(json.dumps({**written, section: value}))
                status, stdout, stderr = self.run_checker(arguments)
                self.assertEqual((1, ''), (status, stderr), stdout)
                self.assertTrue([line for line in stdout.splitlines()
                                 if line.startswith('FAIL NATIVE-506 manifest:')], stdout)
                self.assertNotIn('PASS NATIVE-503', stdout)
                self.assertNotIn('PASS: NativeLibraryArtifact', stdout)
                self.assertFalse((base / 'summary.md').exists())

    MALFORMED_DEPENDENCIES = {
        'not a list': {},
        'empty': [],
        'entry is not an object': ['not-a-record'],
        'entry without a path': [{'coordinates': 'io.sirix:sirix-core:1.0.0'}],
        'entry whose path is null': [{'path': None}],
        'entry whose path is empty': [{'path': ''}],
        'entry whose path is a number': [{'path': 7}],
        'entry whose coordinates are a number': [{'path': '/x', 'coordinates': 5}],
        'entry whose coordinates are a list': [{'path': '/x', 'coordinates': ['a']}],
    }

    def assertCouldNotRun(self, status, stdout, stderr, named=None):
        """The could-not-run ending: exit 2, one named reason, no verdict of any kind."""
        self.assertEqual(2, status, stdout + stderr)
        self.assertNotIn('Traceback', stderr)
        self.assertEqual(1, len(stderr.strip().splitlines()), stderr)
        self.assertTrue(stderr.startswith('check_library: '), stderr)
        if named is not None:
            self.assertIn(named, stderr)
        self.assertEqual([], [line for line in stdout.splitlines()
                              if line.startswith(('PASS', 'FAIL'))], stdout)

    def test_an_input_that_is_not_utf8_names_the_file_it_could_not_read(self):
        base, arguments = self.arrange(self.good)
        unreadable = base / 'not-utf8.txt'
        unreadable.write_bytes(b'\xac\xed\x00\x05')
        for option in ('--symbols', '--needed', '--metadata-inventory', '--properties',
                       '--link-log', '--dependencies', '--manifest'):
            with self.subTest(option):
                status, stdout, stderr = self.run_checker(
                    self.with_option(arguments, option, str(unreadable)))
                self.assertCouldNotRun(status, stdout, stderr, str(unreadable))

    def test_a_malformed_dependencies_file_cannot_be_verified(self):
        base, arguments = self.arrange(self.good)
        broken = base / 'broken-dependencies.json'
        for name, content in self.MALFORMED_DEPENDENCIES.items():
            with self.subTest(name):
                broken.write_text(json.dumps(content))
                status, stdout, stderr = self.run_checker(
                    self.with_option(arguments, '--dependencies', str(broken)))
                self.assertCouldNotRun(status, stdout, stderr, str(broken))

    def test_a_malformed_dependencies_file_writes_no_manifest(self):
        base, _ = self.arrange(self.good)
        broken = base / 'broken-dependencies.json'
        written = base / 'from-broken.json'
        for name, content in self.MALFORMED_DEPENDENCIES.items():
            with self.subTest(name):
                broken.write_text(json.dumps(content))
                status, stdout, stderr = self.run_checker(
                    ['manifest', '--library', str(self.good.library),
                     '--build-output', str(base / 'build-output.json'),
                     '--dependencies', str(broken), '--output', str(written)])
                self.assertCouldNotRun(status, stdout, stderr, str(broken))
                self.assertFalse(written.exists())

    def test_an_unexpected_internal_error_is_reported_as_could_not_run(self):
        base, arguments = self.arrange(self.good)
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(checker, 'artifact_facts', side_effect=RuntimeError('boom')), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            status = checker.main(arguments)
        self.assertCouldNotRun(status, out.getvalue(), err.getvalue())
        self.assertFalse((base / 'summary.md').exists())

    def test_the_pin_command_prints_the_repository_pin(self):
        result = subprocess.run([sys.executable, str(HERE / 'check_library.py'), 'pin'],
                                capture_output=True, text=True)
        self.assertEqual(0, result.returncode)
        self.assertEqual(checker.toolchain_pin(ROOT / '.github/workflows') + '\n', result.stdout)

    def agreeing(self, *versions):
        """A workflow directory, and a step-output file that already holds one line."""
        base = self.directory()
        base.mkdir()
        workflows = base / 'workflows'
        workflows.mkdir()
        for number, version in enumerate(versions):
            (workflows / f'w{number}.yml').write_text(ToolchainTest.STEP.format(version=version))
        output = base / 'github-output'
        output.write_text('built=yes\n')
        return base, workflows, output

    def test_the_pin_command_writes_the_one_pin_as_a_step_output(self):
        """`$GITHUB_OUTPUT` holds one `name=value` line per output, appended by the step."""
        _, workflows, output = self.agreeing("'25.6.5.1'", '"25.6.5.1"')
        status, stdout, stderr = self.run_checker(
            ['pin', '--workflows', str(workflows), '--github-output', str(output)])
        self.assertEqual(0, status, stdout + stderr)
        self.assertEqual('25.6.5.1\n', stdout)
        self.assertEqual('built=yes\nversion=25.6.5.1\n', output.read_text())

    def test_a_pin_the_workflows_disagree_on_writes_no_step_output(self):
        base, workflows, output = self.agreeing("'25.6.5.1'", "'25.0.3'")
        status, stdout, stderr = self.run_checker(
            ['pin', '--workflows', str(workflows), '--github-output', str(output)])
        self.assertCouldNotRun(status, stdout, stderr, 'pin different GraalVM versions')
        self.assertEqual('built=yes\n', output.read_text())
        absent = base / 'absent-output'
        status, stdout, stderr = self.run_checker(
            ['pin', '--workflows', str(workflows), '--github-output', str(absent)])
        self.assertCouldNotRun(status, stdout, stderr, 'pin different GraalVM versions')
        self.assertFalse(absent.exists())


if __name__ == '__main__':
    unittest.main()
