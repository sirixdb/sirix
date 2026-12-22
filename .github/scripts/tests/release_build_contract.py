"""What the build publishes, and that a staged deployment stays unreleased (OPS-104, OPS-105).

Both answers come from the owner of the question, not from its source: Gradle is asked which
modules a release publishes and whether their deployment is released automatically, and the
smoke test is run to see which modules it really asks a consumer build to resolve.

This needs a JDK and Gradle, so it is not part of the Python tooling suite. The `Compile and
package` job of gradle.yml runs it on every push and pull request:

    python3 .github/scripts/tests/release_build_contract.py
"""
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import unittest

from release_fixture import run_alone


ROOT = Path(__file__).resolve().parents[3]

# The plugin wires `enableAutomaticMavenCentralPublishing` into a module's Maven Central publish
# task exactly when the deployment is to be released automatically
# (com.vanniktech.maven.publish, MavenPublishBaseExtension.publishToMavenCentral). Reporting the
# two sets separately keeps "is published" and "is released without asking" apart.
PROBE = """
import org.gradle.api.publish.maven.tasks.PublishToMavenRepository

gradle.projectsEvaluated {
    def published = [] as TreeSet
    def automatic = [] as TreeSet
    gradle.rootProject.allprojects.each { project ->
        project.tasks.withType(PublishToMavenRepository).each { task ->
            if (!task.enabled || task.repository?.name != 'mavenCentral') {
                return
            }
            published.add(project.name)
            if (task.taskDependencies.getDependencies(task)*.name.contains('enableAutomaticMavenCentralPublishing')) {
                automatic.add(project.name)
            }
        }
    }
    println('published-modules=' + published.join(' '))
    println('automatic-release=' + automatic.join(' '))
}
"""

RECORDING_GRADLE = '#!' + sys.executable + r''' -I
import json, os, sys
with open(os.environ['CALLS'], 'a') as log:
    print(json.dumps(sys.argv[1:]), file=log)
print('the consumer build is not run here', file=sys.stderr)
sys.exit(1)
'''


def ask_gradle(*properties):
    """What the real build reports about its Maven Central publications, with these properties."""
    with tempfile.TemporaryDirectory() as directory:
        probe = Path(directory, 'publishing-probe.gradle')
        probe.write_text(PROBE)
        done = subprocess.run([str(ROOT / 'gradlew'), '--console=plain', '-q', '-I', str(probe), *properties, 'help'],
                              cwd=ROOT, capture_output=True, text=True, check=False)
    if done.returncode != 0:
        raise AssertionError(f'gradlew {" ".join(properties)} failed:\n{done.stdout}\n{done.stderr}')
    reported = dict(re.findall(r'(?m)^(published-modules|automatic-release)=(.*)$', done.stdout))
    if set(reported) != {'published-modules', 'automatic-release'}:
        raise AssertionError(f'the probe reported nothing:\n{done.stdout}\n{done.stderr}')
    return {name: set(value.split()) for name, value in reported.items()}


def ask_the_smoke_test():
    """The modules the jar smoke test really asks a consumer build to resolve."""
    with tempfile.TemporaryDirectory() as directory:
        workspace = Path(directory)
        shutil.copytree(ROOT / 'tests/release', workspace / 'tests/release')
        gradlew = workspace / 'gradlew'
        gradlew.write_text(RECORDING_GRADLE)
        gradlew.chmod(0o755)
        calls = workspace / 'calls'
        calls.touch()
        temporary = workspace / 'tmp'
        temporary.mkdir()
        run, left = run_alone([str(workspace / 'tests/release/smoke.sh'), 'maven:1.2.3'],
                              {**os.environ, 'CALLS': str(calls), 'TMPDIR': str(temporary)})
        recorded = [json.loads(line) for line in calls.read_text().splitlines()]
    if left:
        raise AssertionError(f'the smoke test left a process behind: {left}')
    if run.returncode != 1 or 'resolve' not in run.stderr:
        raise AssertionError(f'the smoke test did not stop at the resolution:\n{run.stdout}\n{run.stderr}')
    asked = [argument for call in recorded for argument in call if argument.startswith('-PsmokeModules=')]
    if len(asked) != 1:
        raise AssertionError(f'expected one resolution of the published modules, got {recorded}')
    return set(asked[0].removeprefix('-PsmokeModules=').split(','))


class PublishingContractTest(unittest.TestCase):
    """The release uploads every module it publishes and releases none of them before the smoke test."""

    @classmethod
    def setUpClass(cls):
        cls.released = ask_gradle()
        cls.staged = ask_gradle('-PmavenCentralStaged=true')
        cls.tested = ask_the_smoke_test()

    def test_a_staged_deployment_is_not_released_automatically(self):
        self.assertEqual(set(), self.staged['automatic-release'])
        # The property changes when a deployment becomes public, never what is in it.
        self.assertEqual(self.released['published-modules'], self.staged['published-modules'])

    def test_without_the_property_a_deployment_is_released_as_before(self):
        self.assertEqual(self.released['published-modules'], self.released['automatic-release'])
        self.assertNotEqual(set(), self.released['published-modules'])

    def test_the_smoke_test_covers_every_published_module(self):
        self.assertEqual(self.released['published-modules'], self.tested)


if __name__ == '__main__':
    unittest.main()
