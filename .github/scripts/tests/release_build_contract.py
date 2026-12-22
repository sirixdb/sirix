"""What the build publishes, and that a staged deployment stays unreleased (OPS-104, OPS-105).

Every answer comes from the owner of the question, not from its source: Gradle is asked which
modules a release publishes, whether their deployment is released automatically and which jar
provides the publishing plugin, the sentence that names a deployment is taken from that jar, and
the smoke test is run to see which modules it really asks a consumer build to resolve.

This needs a JDK and Gradle, so it is not part of the Python tooling suite. The `Compile and
package` job of gradle.yml runs it on every push and pull request:

    python3 .github/scripts/tests/release_build_contract.py
"""
import json
import os
from pathlib import Path
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import unittest
import zipfile

from release_fixture import run_alone


ROOT = Path(__file__).resolve().parents[3]

# The plugin wires `enableAutomaticMavenCentralPublishing` into a module's Maven Central publish
# task exactly when the deployment is to be released automatically
# (com.vanniktech.maven.publish, MavenPublishBaseExtension.publishToMavenCentral). Reporting the
# two sets separately keeps "is published" and "is released without asking" apart. The jar is the
# one that provides the applied plugin, so the upload sentence is read from the artifact this
# build really resolves. A classified artifact is reported as `<module>:<classifier>`, because a
# user asks for one by that pair.
PROBE = """
import org.gradle.api.publish.maven.tasks.PublishToMavenRepository

gradle.projectsEvaluated {
    def published = [] as TreeSet
    def automatic = [] as TreeSet
    def classified = [] as TreeSet
    def jars = [] as TreeSet
    gradle.rootProject.allprojects.each { project ->
        def plugin = project.plugins.findPlugin('com.vanniktech.maven.publish')
        if (plugin != null) {
            jars.add(plugin.class.protectionDomain.codeSource.location.toURI().path)
        }
        project.tasks.withType(PublishToMavenRepository).each { task ->
            if (!task.enabled || task.repository?.name != 'mavenCentral') {
                return
            }
            published.add(project.name)
            task.publication.artifacts.each { artifact ->
                if (artifact.classifier) {
                    classified.add(project.name + ':' + artifact.classifier)
                }
            }
            if (task.taskDependencies.getDependencies(task)*.name.contains('enableAutomaticMavenCentralPublishing')) {
                automatic.add(project.name)
            }
        }
    }
    println('published-modules=' + published.join(' '))
    println('automatic-release=' + automatic.join(' '))
    println('classified-artifacts=' + classified.join(' '))
    println('publish-plugin-jar=' + jars.join(' '))
}
"""

RECORDING_GRADLE = '#!' + sys.executable + r''' -I
import json, os, sys
with open(os.environ['CALLS'], 'a') as log:
    print(json.dumps(sys.argv[1:]), file=log)
print('the consumer build is not run here', file=sys.stderr)
sys.exit(1)
'''


# The service of the plugin that uploads the bundle and reports the deployment the release then
# promotes. Its own string table is the oracle for that sentence.
SERVICE = 'com/vanniktech/maven/publish/central/MavenCentralBuildService'

# Where a value goes in a template that the JVM's string concatenation fills in.
PLACEHOLDER = '\u0001'

# What a filled-in template says: the deployment last, coordinates wherever else a value goes.
COORDINATES = 'io.sirix-1.0.0'
DEPLOYMENT = '7f3c1a2b-4d5e-4f60-8a9b-0c1d2e3f4a5b'

# How many bytes a constant-pool entry that is not a string takes, by tag (JVMS 4.4).
CONSTANT = {3: 4, 4: 4, 5: 8, 6: 8, 7: 2, 8: 2, 9: 4, 10: 4, 11: 4, 12: 4, 15: 3, 16: 2, 17: 4, 18: 4, 19: 2, 20: 2}


def constants(classfile):
    """Every string in the constant pool of a compiled class, read as JVMS 4.4 defines it."""
    count, = struct.unpack_from('>H', classfile, 8)
    at, index, found = 10, 1, []
    while index < count:
        tag = classfile[at]
        at += 1
        if tag == 1:
            length, = struct.unpack_from('>H', classfile, at)
            found.append(classfile[at + 2:at + 2 + length].decode('utf-8', 'replace'))
            at += 2 + length
        else:
            at += CONSTANT[tag]
            if tag in (5, 6):
                index += 1
        index += 1
    return found


def reported_by_the_plugin(jar, deployment):
    """Every line the upload service can report, each with this deployment in the last place."""
    with zipfile.ZipFile(jar) as archive:
        classes = [name for name in archive.namelist() if name.startswith(SERVICE) and name.endswith('.class')]
        if not classes:
            raise AssertionError(f'{SERVICE} is not in {jar}: the plugin changed, '
                                 'see UPLOADED in maven_central.py')
        templates = [text for name in classes for text in constants(archive.read(name)) if PLACEHOLDER in text]
    if not templates:
        raise AssertionError(f'{SERVICE} fills in nothing in {jar}: the plugin changed, '
                             'see UPLOADED in maven_central.py')
    lines = []
    for template in templates:
        parts = template.split(PLACEHOLDER)
        values = [COORDINATES] * (len(parts) - 2) + [deployment]
        lines.append(''.join(part + value for part, value in zip(parts, values)) + parts[-1])
    return lines


def run_gradle(*properties):
    """The real build, configured with these properties and asked to report its publications."""
    with tempfile.TemporaryDirectory() as directory:
        probe = Path(directory, 'publishing-probe.gradle')
        probe.write_text(PROBE)
        return subprocess.run([str(ROOT / 'gradlew'), '--console=plain', '-q', '-I', str(probe), *properties, 'help'],
                              cwd=ROOT, capture_output=True, text=True, check=False)


def ask_gradle(*properties):
    """What the real build reports about its Maven Central publications, with these properties."""
    done = run_gradle(*properties)
    if done.returncode != 0:
        raise AssertionError(f'gradlew {" ".join(properties)} failed:\n{done.stdout}\n{done.stderr}')
    reported = dict(re.findall(r'(?m)^(published-modules|automatic-release|classified-artifacts'
                               r'|publish-plugin-jar)=(.*)$', done.stdout))
    if set(reported) != {'published-modules', 'automatic-release', 'classified-artifacts', 'publish-plugin-jar'}:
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
    """The release uploads every module it publishes, releases none of them before the smoke test,
    and promotes the deployment that the plugin reported for that upload."""

    @classmethod
    def setUpClass(cls):
        cls.released = ask_gradle()
        cls.staged = ask_gradle('-PmavenCentralStaged=true')
        cls.unstaged = ask_gradle('-PmavenCentralStaged=false')
        cls.tested = ask_the_smoke_test()

    def test_a_staged_deployment_is_not_released_automatically(self):
        self.assertEqual(set(), self.staged['automatic-release'])
        # The property changes when a deployment becomes public, never what is in it.
        self.assertEqual(self.released['published-modules'], self.staged['published-modules'])

    def test_without_the_property_a_deployment_is_released_as_before(self):
        self.assertEqual(self.released['published-modules'], self.released['automatic-release'])
        self.assertNotEqual(set(), self.released['published-modules'])

    def test_false_publishes_and_releases_what_no_property_does(self):
        self.assertEqual(self.released['published-modules'], self.unstaged['published-modules'])
        self.assertEqual(self.released['automatic-release'], self.unstaged['automatic-release'])

    def test_a_value_that_is_neither_true_nor_false_stops_the_build(self):
        for given in ['-PmavenCentralStaged', '-PmavenCentralStaged=yes']:
            with self.subTest(given=given):
                done = run_gradle(given)
                self.assertNotEqual(0, done.returncode, f'{given} configured the build:\n{done.stdout}')
                said = done.stdout + done.stderr
                for named in ['mavenCentralStaged', "'true'", "'false'"]:
                    self.assertIn(named, said)

    def test_the_fat_jar_of_the_rest_server_is_published(self):
        # docs/QUICKSTART.md points a user at this classifier on Maven Central, and the consumer
        # build of the jars smoke test resolves `io.sirix:sirix-rest-api:<version>:fat`.
        self.assertIn('sirix-rest-api:fat', self.released['classified-artifacts'])

    def test_the_smoke_test_covers_every_published_module(self):
        self.assertEqual(self.released['published-modules'], self.tested)

    def test_the_release_reads_the_deployment_the_plugin_reports(self):
        # The sentence comes from the plugin's own class, never from a copy here. What this cannot
        # show is the level it is logged at; only a real publish log shows that.
        jar, = self.released['publish-plugin-jar']
        understood = []
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory, 'publish.log')
            for line in reported_by_the_plugin(jar, DEPLOYMENT):
                log.write_text('> Task :sirix-core:publishMavenPublicationToMavenCentralRepository\n'
                               f'{line}\nBUILD SUCCESSFUL in 3m 14s\n', encoding='utf-8')
                done = subprocess.run([sys.executable, '-I', str(ROOT / '.github/scripts/maven_central.py'),
                                       'deployment-id', str(log)], capture_output=True, text=True, check=False)
                if done.returncode == 0:
                    understood.append(done.stdout)
        self.assertEqual([f'{DEPLOYMENT}\n'], understood, 'the plugin changed, see UPLOADED in maven_central.py')


if __name__ == '__main__':
    unittest.main()
