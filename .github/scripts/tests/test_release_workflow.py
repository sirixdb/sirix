"""The release workflow stages, tests, and only then publishes (OPS-103 to OPS-106).

These are checks of the workflow file: what GitHub would run, in which order, and what a failure
stops. The rehearsal on GitHub is the end-to-end proof.
"""
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

import yaml


ROOT = Path(__file__).resolve().parents[3]
WORKFLOW = yaml.safe_load((ROOT / '.github/workflows/release.yml').read_text())
JOBS = WORKFLOW['jobs']
RELEASE_ONLY = "needs.plan.outputs.rehearsal == 'false'"
REHEARSAL_ONLY = "needs.plan.outputs.rehearsal == 'true'"
# What makes something public. Drafts, untagged images and unreleased deployments do not.
PROMOTES = re.compile(r'maven_central\.py release|draft=false|imagetools create')


def needs(job):
    value = JOBS[job].get('needs', [])
    return {value} if isinstance(value, str) else set(value)


def upstream(job):
    """Every job that must succeed before this one starts, unless its condition says otherwise."""
    found = set()
    pending = [job]
    while pending:
        for name in needs(pending.pop()) - found:
            found.add(name)
            pending.append(name)
    return found


def steps(job):
    return JOBS[job].get('steps', [])


def text(step):
    return yaml.safe_dump(step, width=10000)


def script(job, name):
    return next(step['run'] for step in steps(job) if step['name'] == name)


def run_step(run, **environment):
    """Run a step's script like GitHub does and return its status, outputs and printed text."""
    with tempfile.TemporaryDirectory() as directory:
        output = Path(directory, 'output')
        output.touch()
        done = subprocess.run(['bash', '-e', '-c', run], cwd=ROOT, capture_output=True, text=True, check=False,
                              env={'PATH': os.environ['PATH'], 'GITHUB_OUTPUT': str(output),
                                   'GITHUB_STEP_SUMMARY': str(Path(directory, 'summary')), **environment})
        return done.returncode, dict(line.split('=', 1) for line in output.read_text().splitlines()), done.stdout


class BlockingTest(unittest.TestCase):
    def test_only_the_publish_job_promotes(self):
        promoting = {job for job in JOBS for step in steps(job) if PROMOTES.search(text(step))}
        self.assertEqual({'publish'}, promoting)
        self.assertEqual(3, sum(bool(PROMOTES.search(text(step))) for step in steps('publish')))

    def test_publish_waits_for_every_gate_and_has_no_way_around_it(self):
        self.assertLessEqual({'smoke', 'durability', 'stage-binaries', 'stage-jars', 'stage-image'}, needs('publish'))
        # Without a condition of its own a job is skipped unless everything it needs succeeded.
        self.assertNotIn('if', JOBS['publish'])
        for job in upstream('publish') - {'plan'}:
            self.assertNotIn('if', JOBS[job], job)

    def test_no_failure_is_swallowed(self):
        for name, job in JOBS.items():
            self.assertNotIn('continue-on-error', text(job), name)
        for job in upstream('publish') | {'publish'}:
            for step in steps(job):
                self.assertNotRegex(str(step.get('if', '')), r'always\(|failure\(|cancelled\(', step['name'])
                self.assertNotRegex(step.get('run', ''), r'\|\| (true|:)|set \+e', step['name'])
                if re.search(r'(?m)^[^#]*[^|]\|(?!\|)', step.get('run', '')) and 'tee' in step['run']:
                    # Only an explicit bash gets pipefail from GitHub.
                    self.assertEqual('bash', step.get('shell'), step['name'])

    def test_smoke_tests_start_from_what_was_staged(self):
        self.assertLessEqual({'stage-binaries', 'stage-jars', 'stage-image'}, needs('smoke'))
        release_steps = [text(step) for step in steps('smoke') if REHEARSAL_ONLY not in str(step.get('if', ''))]
        joined = '\n'.join(release_steps)
        for source in ['releases/assets/$id', 'publisher/deployment/${DEPLOYMENT:?}/download/',
                       'image:$IMAGE@${DIGEST:?}']:
            self.assertIn(source, joined)
        self.assertNotIn('download-artifact', joined)

    def test_staging_publishes_nothing(self):
        draft = next(step for step in steps('stage-binaries') if 'action-gh-release' in step.get('uses', ''))
        self.assertIs(True, draft['with']['draft'])
        uploads = [step['run'] for step in steps('stage-jars') if 'publishAllPublications' in step.get('run', '')]
        self.assertEqual(1, len(uploads))
        self.assertIn('-PmavenCentralStaged=true', uploads[0])
        push = script('stage-image', 'Build and push the image by digest')
        self.assertIn('push-by-digest=true', push)
        self.assertNotIn('--tag', push)

    def test_the_build_leaves_a_staged_deployment_unreleased(self):
        self.assertRegex((ROOT / 'build.gradle').read_text(),
                         r"publishToMavenCentral\(!providers\.gradleProperty\('mavenCentralStaged'\)")

    def test_promotion_names_exactly_what_was_tested(self):
        promotion = text(steps('publish'))
        for tested in ['needs.stage-jars.outputs.deployment', 'needs.stage-binaries.outputs.release-id',
                       'needs.stage-image.outputs.digest']:
            self.assertIn(tested, promotion)
        self.assertNotRegex(promotion, r'gradlew|docker (compose )?build |buildx build|action-gh-release')

    def test_a_blocked_release_drops_its_deployment(self):
        condition = JOBS['discard']['if']
        self.assertIn("needs.publish.result == 'skipped'", condition)
        self.assertIn(RELEASE_ONLY, condition)


class CoverageTest(unittest.TestCase):
    def test_every_kind_of_artifact_is_tested(self):
        self.assertEqual({'cli', 'rest', 'image', 'jars'}, set(JOBS['smoke']['strategy']['matrix']['artifact']))
        self.assertEqual({('cli', 'sirix-cli'), ('rest', 'sirix-rest-api')},
                         {(entry['id'], entry['binary']) for entry in JOBS['native']['strategy']['matrix']['include']})
        for artifact, step in [('cli', 'native archive'), ('rest', 'native archive'), ('image', 'container image'),
                               ('jars', 'Maven Central deployment')]:
            with self.subTest(artifact):
                step = next(s for s in steps('smoke') if s['name'].endswith(step))
                self.assertIn(f"matrix.artifact == '{artifact}'", step['if'])
                self.assertIn('tests/release/smoke.sh', step['run'])

    def test_every_published_module_is_tested(self):
        included = set(re.findall(r"include\(':([\w-]+)'\)", (ROOT / 'settings.gradle').read_text()))
        listed = re.search(r'published_modules=\(([^)]*)\)', (ROOT / 'tests/release/smoke-jars.sh').read_text())
        # sirix-pit-changed-lines turns its publications off (tools/pit-changed-lines/build.gradle).
        self.assertEqual(included - {'sirix-pit-changed-lines'}, set(listed.group(1).split()))

    def test_a_release_accepts_no_extra_repository(self):
        for step in steps('smoke'):
            if 'SMOKE_EXTRA_REPOSITORY' in text(step):
                self.assertIn(REHEARSAL_ONLY, step['if'])


class ProfileTest(unittest.TestCase):
    def test_the_profile_comes_from_this_run(self):
        runs = [step.get('run', '') for step in steps('native')]
        order = [next(i for i, run in enumerate(runs) if part in run)
                 for part in ['-Ppgo-instrument', 'train-profile.sh', '"-Ppgo=${PROFILES:?}"', 'package-native.sh']]
        self.assertEqual(sorted(order), order)
        self.assertIn('$RUNNER_TEMP/profile', runs[order[1]])
        self.assertEqual({'plan'}, needs('native'))
        self.assertNotRegex(text(steps('native')), r'actions/cache|download-artifact')

    def test_no_profile_is_stored_in_the_repository(self):
        tracked = subprocess.run(['git', 'ls-files', '--', '*.iprof'], cwd=ROOT, check=True, capture_output=True)
        self.assertEqual(b'', tracked.stdout)


class RehearsalTest(unittest.TestCase):
    def mode(self, event, rehearse=''):
        return run_step(script('plan', 'Resolve the mode'), EVENT_NAME=event, REHEARSE=rehearse)

    def test_modes(self):
        self.assertEqual({'rehearsal': 'false', 'break': ''}, self.mode('push')[1])
        inputs = WORKFLOW[True]['workflow_dispatch']['inputs']['rehearse']
        self.assertEqual('no', inputs['default'])
        breaks = [option.removeprefix('break-') for option in inputs['options'] if option.startswith('break-')]
        self.assertEqual(set(JOBS['smoke']['strategy']['matrix']['artifact']), set(breaks))
        self.assertEqual({'rehearsal': 'false', 'break': ''}, self.mode('workflow_dispatch', 'no')[1])
        self.assertEqual({'rehearsal': 'true', 'break': ''}, self.mode('workflow_dispatch', 'pass')[1])
        for artifact in breaks:
            self.assertEqual({'rehearsal': 'true', 'break': artifact},
                             self.mode('workflow_dispatch', f'break-{artifact}')[1])
        for event, rehearse in [('workflow_dispatch', ''), ('workflow_dispatch', 'yes'), ('push', 'pass')]:
            self.assertEqual((1, {}), self.mode(event, rehearse)[:2])

    def test_each_break_is_applied(self):
        broken = {'native': "needs.plan.outputs.break == matrix.id", 'stage-image': '"$BREAK" = image',
                  'stage-jars': '"$BREAK" = jars'}
        for job, condition in broken.items():
            step = next(step for step in steps(job) if 'break-artifact.sh' in step.get('run', ''))
            self.assertIn(condition, step['if'] + step['run'])
            self.assertIn(REHEARSAL_ONLY, step['if'])

    def test_no_credential_is_read_and_nothing_is_published(self):
        for name in JOBS:
            for step in steps(name):
                content = text(step)
                credential = set(re.findall(r'secrets\.(\w+)', content)) - {'GITHUB_TOKEN'}
                public = PROMOTES.search(content) or 'action-gh-release' in content or 'push=true' in content \
                    or 'login-action' in content or 'publishAllPublications' in content
                if (credential or public) and name != 'discard':
                    self.assertIn(RELEASE_ONLY, step.get('if', ''), f'{name}: {step["name"]}')

    def test_the_verdict(self):
        run = script('rehearsal', 'Compare the outcome with the rehearsed one')
        self.assertIn('always()', JOBS['rehearsal']['if'])
        self.assertLessEqual({'smoke', 'publish'}, needs('rehearsal'))
        for broken, smoke, publish, status in [
            ('', 'success', 'success', 0),
            ('', 'success', 'skipped', 1),
            ('', 'failure', 'skipped', 1),
            ('cli', 'failure', 'skipped', 0),
            ('cli', 'failure', 'success', 1),
            ('cli', 'success', 'success', 1),
            ('cli', 'skipped', 'skipped', 1),
            ('cli', 'cancelled', 'skipped', 1),
        ]:
            with self.subTest(broken=broken, smoke=smoke, publish=publish):
                self.assertEqual(status, run_step(run, BREAK=broken, SMOKE=smoke, PUBLISH=publish)[0])


class TagTest(unittest.TestCase):
    VERSION = re.search(r'(?m)^version=(.*)$', (ROOT / 'gradle.properties').read_text()).group(1)

    def test_the_tag_follows_the_event(self):
        run = script('plan', 'Resolve release tag')
        for event, ref, given, expected in [
            ('push', 'refs/tags/sirix-1.2.3', '', 'sirix-1.2.3'),
            ('push', 'refs/heads/release/sirix-1.2.3', '', 'sirix-1.2.3'),
            ('workflow_dispatch', 'refs/heads/main', 'sirix-1.2.3', 'sirix-1.2.3'),
        ]:
            name = ref.split('/', 2)[2]
            outputs = run_step(run, EVENT_NAME=event, GITHUB_REF=ref, GITHUB_REF_NAME=name, INPUT_TAG_NAME=given)[1]
            self.assertEqual({'tag': expected}, outputs)

    def test_the_tag_must_name_the_version_of_the_build(self):
        run = script('plan', 'Validate release tag against gradle.properties')
        self.assertEqual((0, {'version': self.VERSION}), run_step(run, RELEASE_TAG=f'sirix-{self.VERSION}')[:2])
        for tag in ['sirix-0.0.1', self.VERSION, '']:
            self.assertEqual((1, {}), run_step(run, RELEASE_TAG=tag)[:2])


if __name__ == '__main__':
    unittest.main()
