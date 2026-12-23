"""The release publish path refuses SNAPSHOT dependencies (gradle/release-dependencies.gradle).

Each case runs a real Gradle build of a two-module fixture whose publications go to a `mavenCentral`
repository in a temporary directory, so the guard meets the same task types as the release workflow.
The builds pass `--continue`, so a dependency that also fails compilation still reaches the guard and
every refused case can assert the guard's own refusal message rather than any Gradle failure.
Needing a JDK and the Gradle wrapper, this suite runs in the `Compile and package` CI job; the
`Python mutation tooling` lane discovers only `.github/scripts/tests/` and stays JVM-free.
"""
from pathlib import Path
import subprocess
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parents[2]
GUARD = REPO_ROOT / 'gradle/release-dependencies.gradle'
PUBLISH = 'publishAllPublicationsToMavenCentralRepository'
REFUSAL = 'Refusing to publish release 1.0 of :dependent; not released dependencies: '
ROOT_BUILD = """
subprojects {
    apply plugin: 'java-library'
    apply plugin: 'maven-publish'
    group = 'fixture'
    version = providers.gradleProperty('fixtureVersion').get()
    repositories { maven { url = rootProject.file('dependencies') } }
    publishing {
        publications { maven(MavenPublication) { from components.java } }
        repositories { maven { name = 'mavenCentral'; url = rootProject.file('central') } }
    }
}
apply from: '%s'
"""


class ReleaseDependenciesTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.write('settings.gradle', "rootProject.name = 'fixture'\ninclude 'clean', 'dependent'\n")
        self.write('build.gradle', ROOT_BUILD % GUARD.as_posix())
        self.write('clean/build.gradle', '')
        for version in ('1.0', '1.1-SNAPSHOT'):
            self.module('library', version)

    def write(self, relative, text):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def module(self, name, version, dependency=''):
        self.write(f'dependencies/fixture/{name}/{version}/{name}-{version}.pom',
                   '<project><modelVersion>4.0.0</modelVersion><groupId>fixture</groupId>'
                   f'<artifactId>{name}</artifactId><version>{version}</version>'
                   f'<packaging>pom</packaging>{dependency}</project>')

    def publish(self, declaration, version='1.0'):
        self.write('dependent/build.gradle', f'dependencies {{ {declaration} }}\n')
        return subprocess.run(
            [str(REPO_ROOT / 'gradlew'), '-p', str(self.root), '--no-daemon', '--console=plain',
             '--continue', '-Dorg.gradle.jvmargs=-Xmx512m', f'-PfixtureVersion={version}', PUBLISH],
            capture_output=True, text=True)

    def published(self):
        # <module>/<version>: a snapshot publication renames the file to a timestamped name.
        return sorted(path.parent.relative_to(self.root / 'central/fixture').as_posix()
                      for path in self.root.glob('central/**/*.pom'))

    def refused(self, declaration, *coordinates):
        result = self.publish(declaration)
        self.assertNotEqual(0, result.returncode, result.stdout)
        self.assertIn(REFUSAL + ', '.join(coordinates), result.stderr)
        # Not even the module without the offending dependency may leave the build.
        self.assertEqual([], self.published())

    def accepted(self, declaration, version='1.0'):
        result = self.publish(declaration, version)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual([f'clean/{version}', f'dependent/{version}'], self.published())

    def test_release_dependencies_publish(self):
        self.accepted("implementation 'fixture:library:1.0'")

    def test_direct_snapshot_dependency_is_refused(self):
        self.refused("implementation 'fixture:library:1.1-SNAPSHOT'", 'fixture:library:1.1-SNAPSHOT')

    def test_transitive_snapshot_dependency_is_refused(self):
        self.module('middle', '1.0', '<dependencies><dependency><groupId>fixture</groupId>'
                    '<artifactId>library</artifactId><version>1.1-SNAPSHOT</version></dependency></dependencies>')
        self.refused("testImplementation 'fixture:middle:1.0'", 'fixture:library:1.1-SNAPSHOT')

    def test_declared_snapshot_is_refused_when_a_release_wins_resolution(self):
        # The published metadata would still name the snapshot.
        self.module('library', '2.0')
        self.module('middle', '1.0', '<dependencies><dependency><groupId>fixture</groupId>'
                    '<artifactId>library</artifactId><version>2.0</version></dependency></dependencies>')
        self.refused("implementation 'fixture:library:1.1-SNAPSHOT', 'fixture:middle:1.0'",
                     'fixture:library:1.1-SNAPSHOT')

    def test_unresolved_dependency_is_refused(self):
        self.refused("implementation 'fixture:library:9.0'", 'fixture:library:9.0 (unresolved)')

    def test_snapshot_version_may_publish_snapshot_dependencies(self):
        self.accepted("implementation 'fixture:library:1.1-SNAPSHOT'", '2.0-SNAPSHOT')


if __name__ == '__main__':
    unittest.main()
