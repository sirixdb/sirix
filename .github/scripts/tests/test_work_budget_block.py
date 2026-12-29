"""The *Work budgets* block runs every official work budget (spec/CONV-conventions.md, CONV-301)."""
from pathlib import Path
import unittest
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

ROOT = Path(__file__).resolve().parents[3]
# @Verifies("CONV-301")
class WorkBudgetBlockTest(unittest.TestCase):
    def test_the_declared_inventory_matches_the_public_budget_catalogue(self):
        import json
        import re
        from work_budget_selection import INVENTORY as inventory_file
        catalogue = (ROOT / 'bundles/sirix-core/src/test/java/io/sirix/budget/README.md').read_text()
        rows = catalogue.split('## What is here', 1)[1].split('\n## ', 1)[0].splitlines()
        expected = {}
        for row in rows:
            if not row.startswith('| `'):
                continue
            names = re.findall(r'`([^`]+)`', row.split('|')[1])
            module = names[0] if names[0].startswith('sirix-') else 'sirix-core'
            for name in names:
                if name.endswith('Test'):
                    expected.setdefault(module, set()).add(name)
        declared = {module: {name.rpartition('.')[2] for name in names} for module, names in json.loads(inventory_file.read_text()).items()
                    if names}
        self.assertEqual(declared, expected)

    def test_a_comment_is_not_a_command(self):
        from work_budget_selection import commands
        self.assertEqual(commands("\n# Work budgets (fixture)\n"
                                  "# ./gradlew :sirix-core:test --tests 'Fake'\n"
                                  "./gradlew :sirix-core:test --tests 'Real'\n\n"),
                         [['./gradlew', ':sirix-core:test', '--tests', 'Real']])

    def test_gradle_results_must_contain_each_budget(self):
        import tempfile
        from work_budget_selection import selected
        with tempfile.TemporaryDirectory() as directory:
            results = Path(directory)
            (results / 'TEST-fixture.xml').write_text(
                '<testsuite><testcase classname="io.sirix.budget.Real" name="budget">'
                '<skipped/></testcase></testsuite>')
            self.assertEqual(selected(results), {'io.sirix.budget.Real'})

    def test_a_disabled_task_cannot_reuse_old_selection_evidence(self):
        import tempfile
        from unittest.mock import patch
        import work_budget_selection as selection
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'docs').mkdir()
            (root / 'docs/VERIFICATION.md').write_text(
                "\n# Work budgets (fixture)\n./gradlew :sirix-core:test --tests 'Real'\n\n")
            inventory = root / 'inventory.json'
            inventory.write_text('{"sirix-core": ["a.Real"]}')
            results = root / 'build/work-budget-selection/sirix-core/test'
            results.mkdir(parents=True)
            stale = results / 'TEST-Real.xml'
            stale.write_text('<testsuite><testcase classname="a.Real" name="budget"/></testsuite>')
            with patch.object(selection, 'INVENTORY', inventory), \
                    patch.object(selection.subprocess, 'run'):
                with self.assertRaisesRegex(ValueError, 'Real'):
                    selection.verify(root)
            self.assertFalse(stale.exists())


if __name__ == '__main__':
    unittest.main()
