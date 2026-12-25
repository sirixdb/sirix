"""One JDK vendor's outage must not stop a job whose runner image carries no JDK 25."""
from pathlib import Path
import re
import unittest

import yaml


GITHUB = Path(__file__).resolve().parents[2]
ACTION = './.github/actions/setup-jdk'
VENDOR_ACTION = 'actions/setup-java@'


def load(path):
    # BaseLoader keeps the Actions trigger key "on" and every version a string.
    return yaml.load(path.read_text(), Loader=yaml.BaseLoader)


def runner_images(job):
    """The images a job runs on, with a `matrix.os` expression resolved."""
    runs_on = job.get('runs-on', '')
    if 'matrix.os' not in runs_on:
        return {runs_on}
    matrix = job['strategy']['matrix']
    return set(matrix.get('os', [])) | {entry['os'] for entry in matrix.get('include', []) if 'os' in entry}


class JobsWithoutPreinstalledJdkTest(unittest.TestCase):
    def test_arm_linux_jobs_do_not_depend_on_one_vendor(self):
        # The hosted Linux arm64 image is the only one in use that has no JDK 25 in its tool cache.
        checked = 0
        for path in sorted((GITHUB / 'workflows').glob('*.y*ml')):
            for name, job in load(path)['jobs'].items():
                if not any(re.fullmatch(r'ubuntu-.*-arm', image) for image in runner_images(job)):
                    continue
                with self.subTest(workflow=path.name, job=name):
                    uses = [step.get('uses', '') for step in job['steps']]
                    self.assertEqual([], [use for use in uses if use.startswith(VENDOR_ACTION)])
                    if ACTION not in uses:
                        continue  # a job that installs no JDK depends on no vendor
                    checkout = next(i for i, use in enumerate(uses) if use.startswith('actions/checkout@'))
                    self.assertLess(checkout, uses.index(ACTION), 'a local action needs the checkout')
                    checked += 1
        self.assertGreater(checked, 0, 'no Linux arm64 job installs a JDK')


class SetupJdkActionTest(unittest.TestCase):
    def setUp(self):
        self.action = load(GITHUB / 'actions/setup-jdk/action.yml')
        self.steps = self.action['runs']['steps']
        self.temurin, self.fallback, self.report = self.steps

    def test_temurin_is_the_first_choice_and_its_failure_is_survived(self):
        self.assertTrue(self.temurin['uses'].startswith(VENDOR_ACTION))
        self.assertEqual('temurin', self.temurin['with']['distribution'])
        self.assertNotIn('if', self.temurin)
        self.assertEqual('true', self.temurin['continue-on-error'])

    def test_the_fallback_runs_only_after_a_failed_temurin_installation(self):
        # `outcome` is the result before continue-on-error; `conclusion` would always be success.
        self.assertEqual(f"steps.{self.temurin['id']}.outcome == 'failure'", self.fallback['if'])

    def test_the_fallback_is_another_vendor_with_the_same_java_version(self):
        self.assertEqual(self.temurin['uses'], self.fallback['uses'])
        self.assertNotEqual('temurin', self.fallback['with']['distribution'])
        self.assertEqual('${{ inputs.java-version }}', self.temurin['with']['java-version'])
        self.assertEqual(self.temurin['with']['java-version'], self.fallback['with']['java-version'])
        self.assertEqual('true', self.action['inputs']['java-version']['required'])

    def test_a_failure_of_both_fails_the_job(self):
        self.assertNotIn('continue-on-error', self.fallback)
        self.assertNotIn('continue-on-error', self.report)

    def test_the_job_log_names_the_jdk_in_use(self):
        self.assertEqual('java -version', self.report['run'])
        self.assertNotIn('if', self.report)


if __name__ == '__main__':
    unittest.main()
