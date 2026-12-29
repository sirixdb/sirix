#!/usr/bin/env python3
"""CONV-301: compare the documented Gradle selection with the official budget inventory."""
import json
from pathlib import Path
import shlex
import subprocess
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[2]
INVENTORY = Path(__file__).with_name('work_budget_inventory.json')


def commands(text):
    start = text.index('\n# Work budgets (')
    block = text[start:text.index('\n\n', start)].replace('\\\n', '')
    return [shlex.split(line, comments=True) for line in block.splitlines()
            if shlex.split(line, comments=True)[:1] == ['./gradlew']]


def selected(results):
    return {case.attrib['classname'].split('$')[0]
            for path in results.glob('**/TEST-*.xml')
            for case in ET.parse(path).iter('testcase')}


def verify(root=ROOT):
    inventory = json.loads(INVENTORY.read_text())
    for module, expected in inventory.items():
        if not expected:
            continue
        results = root / 'build/work-budget-selection' / module
        for path in results.glob('**/TEST-*.xml'):
            path.unlink()
        for command in commands((root / 'docs/VERIFICATION.md').read_text()):
            if any(token.startswith(f':{module}:') for token in command):
                subprocess.run([*command, '--init-script',
                                str(root / '.github/scripts/work-budget-selection.gradle')],
                               cwd=root, check=True)
        missing = set(expected) - selected(results)
        if missing:
            raise ValueError(f'{module}: budgets not selected by Gradle: {sorted(missing)}')


if __name__ == '__main__':
    verify()
