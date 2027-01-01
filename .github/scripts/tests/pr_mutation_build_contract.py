"""Check the actual opt-in PIT task's memory envelope (CONV-207).

The Build job runs this separately from the JVM-free Python tooling suite.
"""
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[3]
UNINSTRUMENTED_FILE = 'uninstrumented.tsv'  # as pr_mutation.py reads it
PROBE = """
import groovy.json.JsonOutput

gradle.projectsEvaluated {
    def root = gradle.rootProject
    root.tasks.register('probePrMutationMemory') {
        dependsOn ':sirix-pit-changed-lines:jar'
        doLast {
            def pit = root.project(':sirix-core').tasks.named('pitest').get()
            println('pit-memory=' + JsonOutput.toJson([
                main: pit.mainProcessJvmArgs.get(),
                minion: pit.childProcessJvmArgs.get(),
                threads: pit.threads.get()
            ]))
        }
    }
}
"""


# @Verifies("CONV-207")
class PitMemoryContractTest(unittest.TestCase):
    def test_controller_and_minions_fit_the_runner_budget(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            probe = directory / 'probe.gradle'
            probe.write_text(PROBE)
            targets = directory / 'targets.txt'
            targets.write_text('io.sirix.access.Databases\n')
            run = subprocess.run([str(ROOT / 'gradlew'), '--no-daemon',
                                  '-Dorg.gradle.jvmargs=-Xmx2g', '--console=plain', '-q',
                                  '-I', str(probe), '-PprMutationModule=sirix-core',
                                  f'-PprMutationTargetsFile={targets}',
                                  '-PprMutationTests=io.sirix.access.DatabaseOwnershipTest*',
                                  f'-PprMutationReportDir={directory / "report"}', 'probePrMutationMemory'],
                                 cwd=ROOT, capture_output=True, text=True, check=False, timeout=240)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        reported = [line.removeprefix('pit-memory=') for line in run.stdout.splitlines()
                    if line.startswith('pit-memory=')]
        self.assertEqual(len(reported), 1, run.stdout + run.stderr)
        config = json.loads(reported[0])
        self.assertEqual([arg for arg in config['main'] if arg.startswith('-Xmx')], ['-Xmx4g'])
        self.assertEqual([arg for arg in config['minion'] if arg.startswith('-Xmx')], ['-Xmx3g'])
        self.assertIn('-XX:MaxDirectMemorySize=1g', config['minion'])
        self.assertEqual(config['threads'], 2)
        self.assertIn('-XX:+ExitOnOutOfMemoryError', config['main'])
        # CONV-205: PIT hands this agent on to its minions; the reporter reads the file it names.
        agent, = [arg for arg in config['main'] if arg.startswith('-javaagent:')]
        self.assertTrue(agent.endswith('.jar=' + str((directory / 'report').resolve() / UNINSTRUMENTED_FILE)), agent)


if __name__ == '__main__':
    unittest.main()
