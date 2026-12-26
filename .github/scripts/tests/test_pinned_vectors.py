"""Behavioural contracts for the check on pinned vector species. See CONV-310 and VEC-101 to VEC-105
in .github/scripts/pinned_vectors.py."""
import contextlib
import importlib.util
import io
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / 'pinned_vectors.py'
SPEC = importlib.util.spec_from_file_location('pinned_vectors', SCRIPT)
pinned_vectors = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(pinned_vectors)

MAIN = 'bundles/core/src/main/java/Kernel.java'
PINNED = 'static final VectorSpecies<Byte> BYTES = ByteVector.SPECIES_256;\n'
DECIDED = 'static final boolean WIDE = NativeVectors.WIDTH_256;\n'


def run(sources):
    """Exit status, output and error output of the check over a repository with these sources."""
    with tempfile.TemporaryDirectory() as directory:
        for name, text in sources.items():
            path = Path(directory) / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(text if isinstance(text, bytes) else text.encode())
        stdout, stderr = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            code = pinned_vectors.main(['--root', directory])
        return code, stdout.getvalue(), stderr.getvalue()


class SourcesTest(unittest.TestCase):
    """VEC-101."""

    def test_only_main_sources_are_checked(self):
        others = {name: PINNED for name in (
            'bundles/core/src/test/java/KernelTest.java', 'bundles/bench/src/jmh/java/KernelBenchmark.java',
            'bundles/core/src/main/java/Kernel.kt', 'tools/src/main/java/Kernel.java')}
        code, output, _ = run({MAIN: 'class Kernel {}', **others})
        self.assertEqual((0, 'pinned vectors: 1 source(s), 0 pin a species, 0 finding(s)\n'), (code, output))

    def test_comments_and_literals_are_not_code(self):
        for text in ('// ByteVector.SPECIES_256\n', '/* ByteVector.\nSPECIES_256 */', '/** {@link SPECIES_128} */',
                     'String s = "SPECIES_256";', 'String s = "a\\"SPECIES_256";', '"""\n SPECIES_256 " \n"""'):
            with self.subTest(text):
                self.assertEqual([], pinned_vectors.findings(text))

    def test_code_after_a_literal_that_looks_like_a_comment_is_checked(self):
        for text in ('String s = "/*"; ', "char c = '\"'; ", 'String s = "//"; ', '/* " */ ', "// it's\n"):
            with self.subTest(text):
                self.assertEqual(1, len(pinned_vectors.findings(text + PINNED)))


    def test_a_comment_inside_a_guard_hides_nothing(self):
        guard = 'if (BYTES /* its lanes */ .length() >= /* all */ 32) {'
        self.assertEqual([3], [line for line, _ in pinned_vectors.findings(DECIDED + PINNED + guard)])


class DecisionTest(unittest.TestCase):
    """VEC-102."""

    def test_every_pinned_species_needs_the_decision(self):
        for bits in (64, 128, 256, 512):
            for use in (f'ShortVector.SPECIES_{bits}', f'IntVector\n  .SPECIES_{bits}', f'SPECIES_{bits}'):
                with self.subTest(use):
                    self.assertEqual(1, len(pinned_vectors.findings(f'x = {use};')))
                    self.assertEqual([], pinned_vectors.findings(DECIDED + f'x = {use};'))

    def test_a_species_built_from_a_pinned_shape_needs_the_decision(self):
        for bits in (64, 128, 256, 512):
            for use in (f'VectorSpecies.of(byte.class, VectorShape.S_{bits}_BIT)', f'S_{bits}_BIT.withLanes(byte.class)',
                        f'ByteVector.SPECIES_PREFERRED.withShape(VectorShape.S_{bits}_BIT)',
                        f'VectorSpecies.of(byte.class, VectorShape.forBitSize( {bits} ))'):
                with self.subTest(use):
                    self.assertEqual(1, len(pinned_vectors.findings(f'x = {use};')))
                    self.assertEqual([], pinned_vectors.findings(DECIDED + f'x = {use};'))

    def test_a_species_that_follows_the_processor_needs_none(self):
        for use in ('ByteVector.SPECIES_PREFERRED', 'LongVector.SPECIES_MAX', 'VectorShape.S_Max_BIT',
                    'VectorSpecies.of(byte.class, VectorShape.preferredShape())',
                    'VectorSpecies.of(byte.class, VectorShape.forBitSize(LONGS.vectorBitSize()))', 'OS.IS_64_BIT'):
            with self.subTest(use):
                self.assertEqual([], pinned_vectors.findings(f'x = {use};'))

    def test_importing_the_decision_is_not_using_it(self):
        self.assertEqual(1, len(pinned_vectors.findings('import io.sirix.utils.NativeVectors;\n' + PINNED)))

    def test_naming_the_decision_in_a_comment_is_not_using_it(self):
        self.assertEqual(1, len(pinned_vectors.findings('// NativeVectors\n' + PINNED)))


class GuardTest(unittest.TestCase):
    """VEC-103."""

    def refused(self, guard):
        with self.subTest(guard):
            self.assertEqual([3], [line for line, _ in pinned_vectors.findings(f'{DECIDED}{PINNED}{guard}')])

    def allowed(self, guard):
        with self.subTest(guard):
            self.assertEqual([], pinned_vectors.findings(f'{DECIDED}{PINNED}{guard}'))

    def test_a_comparison_with_a_constant_is_refused(self):
        for operator in ('<', '<=', '>', '>=', '==', '!='):
            self.refused(f'if (BYTES.length() {operator} 32) {{')
            self.refused(f'if (32 {operator} BYTES.length()) {{')
        for size in ('length', 'laneCount', 'vectorBitSize', 'vectorByteSize', 'vectorShape'):
            self.refused(f'if (BYTES.{size}() >= MAX_ENTRIES) {{')
            self.refused(f'if (Node.MAX_ENTRIES <= BYTES.{size}()) {{')

    def test_every_way_to_name_the_species_counts(self):
        for name in ('ByteVector.SPECIES_256', 'SPECIES_256', 'this.BYTES', 'BYTES'):
            self.refused(f'if ({name}.length() >= 32) {{')
        self.refused('if (BYTES . length( ) >= 0x20L) {')

    def test_a_species_under_another_name_counts(self):
        for value in ('BYTES', 'OTHER', 'VectorSpecies.of(byte.class, VectorShape.S_256_BIT)',
                      'VectorShape.S_256_BIT.withLanes(byte.class)', 'VectorShape.forBitSize(256).withLanes(byte.class)'):
            self.refused(f'if (RENAMED.length() >= 32) {{}} OTHER = BYTES; RENAMED = {value};')

    def test_a_size_under_another_name_counts(self):
        self.refused('if (LANES >= 32) {} static final int LANES = BYTES.length();')
        self.refused('if (32 > lanes) {} int lanes = ByteVector.SPECIES_256.length();')
        self.allowed('if (n >= 32) {} int n = BYTES.length(); n = key.length;')
        self.allowed('if (n.length() >= 32) {} int n = BYTES.length();')

    def test_arithmetic_over_constants_is_a_constant(self):
        for guard in ('BYTES.length() >= 4 * 8', '2 * MAX_ENTRIES - 1 < BYTES.length()',
                      'wide && 32 <= BYTES.length()', 'BYTES.length() == 32 || wide'):
            self.refused(f'if ({guard}) {{')

    def test_a_computed_value_may_be_compared(self):
        for guard in ('if (span > BYTES.length()) {', 'if (BYTES.length() <= key.length) {',
                      'if (BYTES.length() <= Limits.of(3)) {', 'if (BYTES.length() <= MAX.get()) {',
                      'int n = BYTES.length();', 'i += BYTES.length();', 'if (last - first + 1 > BYTES.length()) {',
                      'if (key.length - BYTES.length() >= 0) {', 'if (0 <= BYTES.length() - span) {',
                      'if (BYTES.length() >= 32 * nodes) {', 'if (n + 2 * MAX_ENTRIES > BYTES.length()) {',
                      'if (nodes << 5 > BYTES.length()) {', 'if (1 < BYTES.length() >> shift) {'):
            self.allowed(guard)

    def test_the_size_of_the_processors_vectors_may_be_compared(self):
        self.allowed('boolean wide = ByteVector.SPECIES_PREFERRED.vectorBitSize() >= 256;')
        self.allowed('if (key.length() >= 32) {')
        self.allowed('if (keys.BYTES.length() >= 32) {')
        self.allowed('final String key = name; if (key.length() >= 32) {')


class ResultTest(unittest.TestCase):
    """VEC-104."""

    def test_findings_are_printed_with_their_place(self):
        code, output, _ = run({MAIN: 'class Kernel {\n' + PINNED + 'boolean b = BYTES.length() >= 32;\n}'})
        self.assertEqual(1, code)
        lines = output.splitlines()
        self.assertTrue(lines[0].startswith(f'{MAIN}:2: pins a vector species without NativeVectors'), lines)
        self.assertTrue(lines[1].startswith(f'{MAIN}:3: compares the size of a pinned species'), lines)
        self.assertEqual('pinned vectors: 1 source(s), 1 pin a species, 2 finding(s)', lines[2])

    def test_the_line_counts_blank_lines_and_the_lines_of_a_comment(self):
        for before in ('\n', '/* two\nlines */ ', '// one\n', 'String s = """\n""";'):
            with self.subTest(before):
                self.assertEqual([2], [line for line, _ in pinned_vectors.findings(before + PINNED)])

    def test_a_kernel_behind_the_decision_passes(self):
        code, output, _ = run({MAIN: DECIDED + PINNED})
        self.assertEqual((0, 'pinned vectors: 1 source(s), 1 pin a species, 0 finding(s)\n'), (code, output))


class FailClosedTest(unittest.TestCase):
    """VEC-105."""

    def test_a_root_without_main_sources_is_refused(self):
        code, output, error = run({'README.md': ''})
        self.assertEqual((2, ''), (code, output))
        self.assertIn('no main source', error)

    def test_a_source_that_is_not_utf8_is_refused(self):
        code, _, error = run({MAIN: b'class \xff {}'})
        self.assertEqual(2, code)
        self.assertIn(f'{MAIN} is not UTF-8', error)


class RepositoryTest(unittest.TestCase):
    """CONV-310: the sources of this repository keep the rule."""

    def test_every_pinned_species_is_behind_the_decision(self):
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout):
            code = pinned_vectors.main([])
        self.assertEqual(0, code, stdout.getvalue())


if __name__ == '__main__':
    unittest.main()
