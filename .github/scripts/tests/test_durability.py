"""Release evidence for TXN-302 and TXN-303 must represent real test executions."""
import contextlib
import importlib.util
import io
from pathlib import Path
import tempfile
import unittest
from xml.etree import ElementTree as ET


GITHUB = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location('scripts.durability', GITHUB / 'scripts/durability.py')
durability = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(durability)

POWER = 'io.sirix.crash.PowerLossSimulationTest'
KILL = 'io.sirix.crash.CrashRecoveryInjectionTest'
DERIVED = 'io.sirix.index.aggregate.DerivedIndexCrashRecoveryTest'


class DurabilityTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.results = Path(directory.name)
        self.report(POWER, 3)
        self.report(KILL, 1)
        self.report(DERIVED, 20)

    def report(self, name, count, outcome=None):
        suite = ET.Element('testsuite', name=name, tests=str(count), time='1.5')
        for index in range(count):
            case = ET.SubElement(suite, 'testcase', classname=name, name=f'boundary-{index}')
            if outcome and index == 0:
                ET.SubElement(case, outcome)
        ET.ElementTree(suite).write(self.results / f'TEST-{name}.xml')

    def test_complete_run_reports_each_duration(self):
        with contextlib.redirect_stdout(io.StringIO()) as output:
            durability.verify(self.results)
        for name, count in [(POWER, 3), (KILL, 1), (DERIVED, 20)]:
            self.assertIn(f'{name} ({count} passed in 1.5 seconds)', output.getvalue())

    def test_missing_harness(self):
        for report in self.results.glob('*.xml'):
            with self.subTest(report=report.name):
                saved = report.read_bytes()
                report.unlink()
                with self.assertRaises(FileNotFoundError), contextlib.redirect_stdout(io.StringIO()):
                    durability.verify(self.results)
                report.write_bytes(saved)

    def test_empty_or_incomplete_suite(self):
        for name, count in [(KILL, 0), (POWER, 2), (DERIVED, 19)]:
            with self.subTest(name=name):
                self.report(name, count)
                with self.assertRaisesRegex(ValueError, name), contextlib.redirect_stdout(io.StringIO()):
                    durability.verify(self.results)
                self.report(name, count + 1)

    def test_one_unsuccessful_invocation_blocks_release(self):
        for outcome in ('skipped', 'failure', 'error'):
            with self.subTest(outcome=outcome):
                self.report(DERIVED, 20, outcome)
                with self.assertRaises(ValueError) as error, contextlib.redirect_stdout(io.StringIO()):
                    durability.verify(self.results)
                self.assertIn(DERIVED, str(error.exception))
                self.assertIn('boundary-0', str(error.exception))
                self.assertIn(outcome, str(error.exception))

    def test_workflow_explicitly_opts_in_and_checks_the_reports(self):
        workflow = (GITHUB / 'workflows/durability.yml').read_text()
        self.assertIn('-Dsirix.crash.run=true', workflow)
        self.assertIn(':sirix-core:durabilityTest', workflow)
        self.assertIn('python3 .github/scripts/durability.py', workflow)

    def test_publication_requires_the_reusable_job(self):
        release = (GITHUB / 'workflows/release.yml').read_text()
        self.assertIn('uses: ./.github/workflows/durability.yml', release)
        self.assertIn('needs: durability', release)
