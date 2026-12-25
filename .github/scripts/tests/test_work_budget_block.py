"""The *Work budgets* block runs every official work budget (spec/CONV-conventions.md, CONV-301)."""
from fnmatch import fnmatchcase
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[3]
CATALOGUE = ROOT / 'bundles/sirix-core/src/test/java/io/sirix/budget/README.md'
# CONV-301: a self-test of a counting instrument asserts what the instrument counts, not a budget.
INSTRUMENT_TESTS = {'SortedViewReadProbeTest', 'CoreDiffReadOracleTest', 'WorkCaptureTest'}
# The classes CONV-301 names one by one, with the module that runs them.
INVENTORY = {
    'io.sirix.access.trx.node.WriterCatalogueHandoffTest': 'sirix-core',
    'io.sirix.index.projection.ProjectionOpenRowGroupTailTest': 'sirix-core',
    'io.sirix.index.projection.RecordKeySetPredicateTest': 'sirix-core',
    'io.sirix.query.TemporalAggregateBoundPresenceTest': 'sirix-query',
    'io.sirix.query.bench.bitemporal.BitemporalTemporalAggregateTimestampTest': 'sirix-query',
    'io.sirix.query.function.jn.temporal.ValidTimeContainerMoveQueryTest': 'sirix-query',
    'io.sirix.query.function.jn.temporal.ValidTimeAdmissionTest': 'sirix-query',
    'io.sirix.query.compiler.translator.BucketedSideReuseInterleavingTest': 'sirix-query'}


def block_selectors():
    """{(module, pattern)} of the `--tests` options of the block's Gradle commands."""
    text = (ROOT / 'docs/VERIFICATION.md').read_text(encoding='utf-8')
    start = text.index('\n# Work budgets (')
    block = re.sub(r'\\\n\s*', '', text[start:text.index('\n\n', start)])
    return {(module, pattern) for command in block.splitlines() if command.startswith('./gradlew ')
            for module, options in re.findall(r" :([\w-]+):\w+((?: --tests ?'[^']+')*)",
                                              re.sub(r"\s*--tests '", " --tests '", command))
            for pattern in re.findall(r"'([^']+)'", options)}


def test_classes():
    """(module, qualified name, text) of every Java and Kotlin test class of the bundles."""
    for path in sorted((ROOT / 'bundles').glob('*/src/test/**/*Test.*')):
        if path.suffix in ('.java', '.kt'):
            text = path.read_text(encoding='utf-8', errors='replace')
            package = re.search(r'^package ([\w.]+)', text, re.MULTILINE)
            if package:
                yield path.relative_to(ROOT).parts[1], f'{package[1]}.{path.stem}', text


# @Verifies("CONV-301")
class WorkBudgetBlockTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.selectors = block_selectors()
        cls.classes = list(test_classes())
        cls.capturing = [(module, name) for module, name, text in cls.classes
                         if re.search(r'\bWorkCapture\b', text)
                         and name.rpartition('.')[2] not in INSTRUMENT_TESTS]
        cls.isolated = {(module, name) for module in ('sirix-core', 'sirix-query')
                        for name in re.findall(r"includeTestsMatching '([\w.]+)'", (
                            ROOT / 'bundles' / module / 'build.gradle').read_text(encoding='utf-8'))}

    def selected(self, module, name):
        return any(module == other and fnmatchcase(name, pattern) for other, pattern in self.selectors)

    def test_the_block_names_the_whole_inventory(self):
        for name, module in INVENTORY.items():
            with self.subTest(name=name):
                self.assertIn((module, name), self.selectors)

    def test_every_class_that_captures_engine_work_is_run(self):
        self.assertLessEqual({(module, name) for name, module in INVENTORY.items()},
                             set(self.capturing))
        missing = [name for module, name in self.capturing
                   if not self.selected(module, name) and (module, name) not in self.isolated]
        self.assertEqual(missing, [], 'add these classes to the Work budgets block (CONV-301)')

    def test_every_selector_runs_a_class(self):
        for module, pattern in self.selectors:
            with self.subTest(pattern=pattern):
                self.assertTrue(any(module == other and fnmatchcase(name, pattern)
                                    for other, name, _ in self.classes))

    def test_every_budget_is_in_the_catalogue(self):
        catalogue = CATALOGUE.read_text(encoding='utf-8')
        named = [pattern for _, pattern in self.selectors if '*' not in pattern]
        for name in sorted({name for _, name in self.capturing} | set(named)):
            simple = name.rpartition('.')[2]
            with self.subTest(name=simple):
                self.assertRegex(catalogue, rf'\n\| [^|]*`{simple}`')

    def test_the_chapter_lists_every_class_outside_the_budget_packages(self):
        chapter = (ROOT / 'spec/CONV-conventions.md').read_text(encoding='utf-8')
        inventory = chapter[chapter.index('## Official budget inventory'):]
        for name in INVENTORY:
            with self.subTest(name=name):
                self.assertIn(f"\n| [{name.rpartition('.')[2]}](", inventory)


if __name__ == '__main__':
    unittest.main()
