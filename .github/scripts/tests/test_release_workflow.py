"""The release workflow stages, tests, and only then publishes (OPS-103 to OPS-106).

The job graph, the conditions and the actions are read from the workflow file as GitHub reads
them: a condition is evaluated, not matched. What a step *does* is read from running it, with a
stand-in for every tool that can reach a service, so a promotion is seen in the call it makes and
not in the way the shell spells it. The rehearsal on GitHub is the end-to-end proof.

The build side of the same contract - which modules a release publishes, and that a staged
deployment is not released automatically - needs Gradle and lives in release_build_contract.py.
"""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest
import zipfile

import yaml


ROOT = Path(__file__).resolve().parents[3]
WORKFLOW = yaml.safe_load((ROOT / '.github/workflows/release.yml').read_text())
JOBS = WORKFLOW['jobs']
VERSION = re.search(r'(?m)^version=(.*)$', (ROOT / 'gradle.properties').read_text()).group(1)
REHEARSAL_ONLY = "needs.plan.outputs.rehearsal == 'true'"
ARTIFACTS = {'cli', 'rest', 'image', 'jars'}

# What the staged artifacts are called below. A promotion must name exactly these.
REPOSITORY = 'sirixdb/sirix'
DEPLOYMENT = '7f3c1a2b-4d5e-4f60-8a9b-0c1d2e3f4a5b'
DIGEST = 'sha256:' + 'ab' * 32
RELEASE_ID = '987654321'

# Every action the workflow may use. None of these can make anything public except
# action-gh-release, which is checked on its own; a new one is reviewed here first.
ACTIONS = {'actions/checkout', 'actions/setup-java', 'actions/upload-artifact', 'actions/download-artifact',
           'gradle/actions/setup-gradle', 'graalvm/setup-graalvm', 'docker/setup-buildx-action',
           'docker/login-action', 'crazy-max/ghaction-import-gpg', 'softprops/action-gh-release'}

# Stands in for every tool a step can reach a service with: records the call, answers what the
# step reads back, and carries out only what cannot publish anything.
TOOL = '#!' + sys.executable + r''' -I
import json, os, sys, zipfile
name = os.path.basename(sys.argv[0])
arguments = sys.argv[1:]
with open(os.environ['CALLS'], 'a') as log:
    print(json.dumps([name, *arguments]), file=log)

def option(flag):
    return arguments[arguments.index(flag) + 1] if flag in arguments else None

if name == 'python3':
    # Only the calls to the portal are refused; every other one is the real interpreter.
    if arguments[:1] and arguments[0].endswith('maven_central.py') and arguments[1:2] != ['deployment-id']:
        sys.exit(0)
    os.execv(sys.executable, [sys.executable, '-I', *arguments])
elif name == 'gradlew':
    print('Uploaded bundle to Central Portal as sirixdb, deployment id: ' + os.environ['DEPLOYMENT'])
    local = [a for a in arguments if a.startswith('-Dmaven.repo.local=')]
    if 'publishToMavenLocal' in arguments and local:
        version = os.environ['VERSION']
        folder = os.path.join(local[0].split('=', 1)[1], 'io/sirix/sirix-query', version)
        os.makedirs(folder, exist_ok=True)
        with zipfile.ZipFile(os.path.join(folder, 'sirix-query-%s.jar' % version), 'w') as jar:
            jar.writestr('io/sirix/query/Main.class', 'code')
elif name == 'docker':
    metadata = option('--metadata-file')
    if metadata:
        with open(metadata, 'w') as written:
            json.dump({'containerimage.digest': os.environ['DIGEST']}, written)
    if 'inspect' in arguments:
        print(os.environ['TAGGED_DIGEST'])
'''
TOOLS = ('gh', 'docker', 'python3', 'curl', 'gpg')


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


def resolve(path, where):
    """The value of a context path. GitHub reads one that was never written as the empty string."""
    parts = path.split('.')
    if parts[0] not in where:
        raise KeyError(f'no {parts[0]} context for {path}')
    value = where
    for part in parts:
        if not isinstance(value, dict) or part not in value:
            return ''
        value = value[part]
    return value


class Expression:
    """The part of GitHub's expression language the release workflow uses, evaluated."""

    TOKEN = re.compile(r"\s*('[^']*'|[A-Za-z_][\w.-]*\(\)|[A-Za-z_][\w.-]*|==|!=|&&|\|\||\(|\))")

    def __init__(self, source, where):
        self.where = where
        self.source = source.strip()
        if self.source.startswith('${{') and self.source.endswith('}}'):
            self.source = self.source[3:-2].strip()
        self.tokens = []
        position = 0
        for match in self.TOKEN.finditer(self.source):
            if match.start() != position:
                break
            self.tokens.append(match.group(1))
            position = match.end()
        if self.source[position:].strip():
            raise ValueError(f'cannot read {self.source!r} from character {position}')
        self.tokens.reverse()

    def take(self, *expected):
        if self.tokens and self.tokens[-1] in expected:
            return self.tokens.pop()
        return None

    def term(self):
        token = self.tokens.pop()
        if token == '(':
            value = self.disjunction()
            if not self.take(')'):
                raise ValueError(f'unclosed bracket in {self.source!r}')
            return value
        if token.startswith("'"):
            return token[1:-1]
        if token == 'always()':
            return True
        if token.endswith('()'):
            raise ValueError(f'{token} is not supported, {self.source!r}')
        return resolve(token, self.where)

    def comparison(self):
        left = self.term()
        operator = self.take('==', '!=')
        if operator is None:
            return left
        right = self.term()
        return left == right if operator == '==' else left != right

    def conjunction(self):
        value = self.comparison()
        while self.take('&&'):
            value = bool(self.comparison()) and bool(value)
        return value

    def disjunction(self):
        value = self.conjunction()
        while self.take('||'):
            value = bool(self.conjunction()) or bool(value)
        return value

    def value(self):
        result = self.disjunction()
        if self.tokens:
            raise ValueError(f'{self.source!r} does not end after {result!r}')
        return result


def enabled(item, where):
    """Whether GitHub would run this job or step; one without a condition always runs."""
    condition = item.get('if')
    return True if condition is None else bool(Expression(str(condition), where).value())


EXPRESSION = re.compile(r'\$\{\{(.+?)\}\}')


def expand(value, where):
    return EXPRESSION.sub(lambda found: str(resolve(found.group(1).strip(), where)), str(value))


def secrets_of(step):
    """The secrets a step reads: they reach it through its `env` and its `with`, nowhere else."""
    values = list(step.get('env', {}).values()) + list((step.get('with') or {}).values())
    return {name for value in values if isinstance(value, str) for name in re.findall(r'secrets\.(\w+)', value)}


def context(rehearsal='false', broken='', deployment=DEPLOYMENT, publish='success', smoke='success', matrix=None):
    """What GitHub knows while it decides whether to run a step of this release."""
    return {
        'github': {'repository_owner': 'sirixdb', 'sha': 'c0ffee' * 6, 'token': 'the-workflow-token',
                   'event_name': 'push', 'repository': REPOSITORY},
        'inputs': {'rehearse': 'no', 'tag_name': ''},
        'runner': {'temp': ''},
        'matrix': matrix or {},
        'secrets': {name: f'the-{name.lower()}' for name in
                    ['GITHUB_TOKEN', 'GPG_PRIVATE_KEY', 'GPG_PASSPHRASE', 'SONATYPE_USERNAME_TOKEN',
                     'SONATYPE_PASSWORD_TOKEN', 'DOCKERHUB_USERNAME', 'DOCKERHUB_TOKEN']},
        'steps': {},
        'needs': {
            'plan': {'outputs': {'rehearsal': rehearsal, 'break': broken, 'version': VERSION,
                                 'tag': f'sirix-{VERSION}'}, 'result': 'success'},
            'durability': {'result': 'success'},
            'native': {'result': 'success'},
            'stage-binaries': {'outputs': {'release-id': RELEASE_ID}, 'result': 'success'},
            'stage-jars': {'outputs': {'deployment': deployment}, 'result': 'success'},
            'stage-image': {'outputs': {'digest': DIGEST}, 'result': 'success'},
            'smoke': {'result': smoke},
            'publish': {'result': publish},
        },
    }


def run_step(run, **environment):
    """Run a step's script like GitHub does and return its status, outputs and printed text."""
    with tempfile.TemporaryDirectory() as directory:
        output = Path(directory, 'output')
        output.touch()
        done = subprocess.run(['bash', '-e', '-c', run], cwd=ROOT, capture_output=True, text=True, check=False,
                              env={'PATH': os.environ['PATH'], 'GITHUB_OUTPUT': str(output),
                                   'GITHUB_STEP_SUMMARY': str(Path(directory, 'summary')), **environment})
        return done.returncode, dict(line.split('=', 1) for line in output.read_text().splitlines()), done.stdout


class JobRun:
    """What running a job did: the calls it made, what it reported, and where it stopped."""

    def __init__(self, calls, outputs, status, printed):
        self.calls = calls
        self.outputs = outputs
        self.status = status
        self.printed = printed


class WorkflowCase(unittest.TestCase):
    """Runs the steps of a job, with a tool that records instead of reaching a service."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        self.workspace = self.directory / 'workspace'
        self.workspace.mkdir()
        for name in ['tests', '.github']:
            (self.workspace / name).symlink_to(ROOT / name)
        self.binaries = self.directory / 'bin'
        self.binaries.mkdir()
        for tool in [self.workspace / 'gradlew', *(self.binaries / name for name in TOOLS)]:
            tool.write_text(TOOL)
            tool.chmod(0o755)
        self.temp = self.directory / 'runner'
        self.temp.mkdir()
        self.calls = self.directory / 'calls'
        self.tagged_digest = DIGEST

    def run_job(self, job, where):
        self.calls.write_text('')
        where['runner'] = {'temp': str(self.temp)}
        where['steps'] = {}
        status, printed = 0, ''
        for step in steps(job):
            if 'run' not in step or not enabled(step, where):
                continue
            output = self.directory / 'step-output'
            output.write_text('')
            environment = {'PATH': f'{self.binaries}{os.pathsep}{os.environ["PATH"]}',
                           'TMPDIR': str(self.temp), 'RUNNER_TEMP': str(self.temp),
                           'GITHUB_OUTPUT': str(output), 'GITHUB_STEP_SUMMARY': str(self.directory / 'summary'),
                           'GITHUB_REPOSITORY': REPOSITORY, 'CALLS': str(self.calls),
                           'DEPLOYMENT': DEPLOYMENT, 'DIGEST': DIGEST, 'VERSION': VERSION,
                           'TAGGED_DIGEST': self.tagged_digest}
            for source in [WORKFLOW.get('env', {}), JOBS[job].get('env', {}), step.get('env', {})]:
                environment.update({name: expand(value, where) for name, value in source.items()})
            shell = ['bash', '-e'] + (['-o', 'pipefail'] if step.get('shell') == 'bash' else []) + ['-c']
            done = subprocess.run([*shell, step['run']], cwd=self.workspace, env=environment,
                                  capture_output=True, text=True, check=False)
            written = dict(line.split('=', 1) for line in output.read_text().splitlines())
            if 'id' in step:
                where['steps'][step['id']] = {'outputs': written}
            status, printed = done.returncode, printed + done.stdout + done.stderr
            if status:
                break
        outputs = {name: expand(value, where) for name, value in JOBS[job].get('outputs', {}).items()}
        return JobRun([json.loads(line) for line in self.calls.read_text().splitlines()], outputs, status, printed)


class BlockingTest(WorkflowCase):
    def test_publish_waits_for_every_gate_and_has_no_way_around_it(self):
        self.assertLessEqual({'smoke', 'durability', 'stage-binaries', 'stage-jars', 'stage-image'}, needs('publish'))
        # Without a condition of its own a job is skipped unless everything it needs succeeded.
        self.assertNotIn('if', JOBS['publish'])
        for job in upstream('publish') - {'plan'}:
            self.assertNotIn('if', JOBS[job], job)

    def test_no_failure_is_swallowed(self):
        for name, job in JOBS.items():
            self.assertNotIn('continue-on-error', job, name)
            for step in job.get('steps', []):
                self.assertNotIn('continue-on-error', step, f'{name}: {step["name"]}')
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

    def test_only_known_actions_run_and_a_release_is_created_as_a_draft(self):
        used = {step['uses'].split('@')[0] for job in JOBS for step in steps(job) if 'uses' in step}
        self.assertLessEqual(used, ACTIONS)
        creating = [(job, step) for job in JOBS for step in steps(job)
                    if step.get('uses', '').startswith('softprops/action-gh-release')]
        self.assertEqual(['stage-binaries'], [job for job, _ in creating])
        for _, step in creating:
            self.assertIs(True, step['with']['draft'])
            self.assertFalse(enabled(step, context(rehearsal='true')))

    def test_staging_the_jars_uploads_without_releasing_them(self):
        run = self.run_job('stage-jars', context())
        self.assertEqual(0, run.status, run.printed)
        self.assertEqual([['gradlew', 'classes', 'testClasses', ':sirix-benchmarks:jmhClasses', '--no-daemon'],
                          ['gradlew', 'publishAllPublicationsToMavenCentralRepository',
                           '-PmavenCentralStaged=true', '--no-daemon'],
                          ['python3', '.github/scripts/maven_central.py', 'deployment-id',
                           f'{self.temp}/publish.log'],
                          ['python3', '.github/scripts/maven_central.py', 'await-validated', DEPLOYMENT]],
                         run.calls)
        # What the release later promotes is the deployment that this upload reported.
        self.assertEqual({'deployment': DEPLOYMENT}, run.outputs)

    def test_staging_the_image_pushes_it_without_a_tag(self):
        run = self.run_job('stage-image', context())
        self.assertEqual(0, run.status, run.printed)
        self.assertEqual([['docker', 'buildx', 'build', '--platform', 'linux/amd64', '--provenance=false',
                           '--metadata-file', f'{self.temp}/image.json', '--output',
                           f'type=image,name={REPOSITORY},push-by-digest=true,name-canonical=true,push=true', '.']],
                         run.calls)
        self.assertEqual({'digest': DIGEST}, run.outputs)

    def test_the_promotion_names_exactly_what_was_tested(self):
        run = self.run_job('publish', context())
        self.assertEqual(0, run.status, run.printed)
        self.assertEqual([
            ['python3', '.github/scripts/maven_central.py', 'release', DEPLOYMENT],
            ['gh', 'api', '--method', 'PATCH', f'repos/{REPOSITORY}/releases/{RELEASE_ID}',
             '-F', 'draft=false', '--jq', '.html_url'],
            ['docker', 'buildx', 'imagetools', 'create', '--prefer-index=false',
             '--tag', f'{REPOSITORY}:{VERSION}', f'{REPOSITORY}@{DIGEST}'],
            ['docker', 'buildx', 'imagetools', 'inspect', f'{REPOSITORY}:{VERSION}', '--format',
             '{{.Manifest.Digest}}'],
        ], run.calls)

    def test_a_tag_that_is_not_the_tested_image_fails_the_promotion(self):
        self.tagged_digest = 'sha256:' + 'cd' * 32
        run = self.run_job('publish', context())
        self.assertEqual(1, run.status)
        self.assertIn(f'{REPOSITORY}:{VERSION} is {self.tagged_digest}, not the tested {DIGEST}', run.printed)

    def test_a_blocked_release_drops_its_deployment(self):
        blocked = context(publish='skipped', smoke='failure')
        self.assertTrue(enabled(JOBS['discard'], blocked))
        run = self.run_job('discard', blocked)
        self.assertEqual(0, run.status, run.printed)
        self.assertEqual([['python3', '.github/scripts/maven_central.py', 'drop', DEPLOYMENT]], run.calls)
        for kept in [context(), context(publish='skipped', deployment=''),
                     context(rehearsal='true', publish='skipped')]:
            self.assertFalse(enabled(JOBS['discard'], kept))


class CoverageTest(unittest.TestCase):
    def test_every_kind_of_artifact_is_tested(self):
        self.assertEqual(ARTIFACTS, set(JOBS['smoke']['strategy']['matrix']['artifact']))
        self.assertEqual({('cli', 'sirix-cli'), ('rest', 'sirix-rest-api')},
                         {(entry['id'], entry['binary']) for entry in JOBS['native']['strategy']['matrix']['include']})
        for name, tested in [('native archive', {'cli', 'rest'}), ('container image', {'image'}),
                             ('Maven Central deployment', {'jars'})]:
            with self.subTest(name):
                step = next(s for s in steps('smoke') if s['name'].endswith(name))
                self.assertEqual(tested, {a for a in ARTIFACTS if enabled(step, context(matrix={'artifact': a}))})
                self.assertIn('tests/release/smoke.sh', step['run'])

    def test_the_staged_image_is_pulled_as_an_authenticated_client(self):
        login = next(step for step in steps('smoke') if step.get('uses', '').startswith('docker/login-action'))
        pull = next(step for step in steps('smoke') if step['name'].endswith('container image'))
        self.assertLess(steps('smoke').index(login), steps('smoke').index(pull))
        self.assertEqual({'image'}, {a for a in ARTIFACTS if enabled(login, context(matrix={'artifact': a}))})
        self.assertFalse(enabled(login, context(rehearsal='true', matrix={'artifact': 'image'})))

    def test_a_release_accepts_no_extra_repository(self):
        for step in steps('smoke'):
            if 'SMOKE_EXTRA_REPOSITORY' in step.get('run', ''):
                self.assertFalse(enabled(step, context(matrix={'artifact': 'jars'})))


class ProfileTest(unittest.TestCase):
    def test_the_profile_comes_from_this_run(self):
        runs = [step.get('run', '') for step in steps('native')]
        order = [next(i for i, run in enumerate(runs) if part in run)
                 for part in ['-Ppgo-instrument', 'train-profile.sh', '"-Ppgo=${PROFILES:?}"', 'package-native.sh']]
        self.assertEqual(sorted(order), order)
        self.assertIn('$RUNNER_TEMP/profile', runs[order[1]])
        self.assertEqual({'plan'}, needs('native'))
        self.assertFalse([step for step in steps('native')
                          if re.search(r'actions/cache|download-artifact', step.get('uses', ''))])

    def test_no_profile_is_stored_in_the_repository(self):
        tracked = subprocess.run(['git', 'ls-files', '--', '*.iprof'], cwd=ROOT, check=True, capture_output=True)
        self.assertEqual(b'', tracked.stdout)


class RehearsalTest(WorkflowCase):
    def mode(self, event, rehearse=''):
        return run_step(script('plan', 'Resolve the mode'), EVENT_NAME=event, REHEARSE=rehearse)

    def test_modes(self):
        self.assertEqual({'rehearsal': 'false', 'break': ''}, self.mode('push')[1])
        inputs = WORKFLOW[True]['workflow_dispatch']['inputs']['rehearse']
        self.assertEqual('no', inputs['default'])
        breaks = [option.removeprefix('break-') for option in inputs['options'] if option.startswith('break-')]
        self.assertEqual(ARTIFACTS, set(breaks))
        self.assertEqual({'rehearsal': 'false', 'break': ''}, self.mode('workflow_dispatch', 'no')[1])
        self.assertEqual({'rehearsal': 'true', 'break': ''}, self.mode('workflow_dispatch', 'pass')[1])
        for artifact in breaks:
            self.assertEqual({'rehearsal': 'true', 'break': artifact},
                             self.mode('workflow_dispatch', f'break-{artifact}')[1])
        for event, rehearse in [('workflow_dispatch', ''), ('workflow_dispatch', 'yes'), ('push', 'pass')]:
            self.assertEqual((1, {}), self.mode(event, rehearse)[:2])

    def test_the_rehearsal_promotes_nothing(self):
        run = self.run_job('publish', context(rehearsal='true'))
        self.assertEqual(0, run.status, run.printed)
        self.assertEqual([], run.calls)
        self.assertIn(f'a release would now make {VERSION} public', run.printed)

    def test_the_rehearsal_stages_into_the_run_and_breaks_nothing_by_itself(self):
        jars = self.run_job('stage-jars', context(rehearsal='true'))
        self.assertEqual(0, jars.status, jars.printed)
        self.assertEqual([['gradlew', 'classes', 'testClasses', ':sirix-benchmarks:jmhClasses', '--no-daemon'],
                          ['gpg', '--batch', '--passphrase', '', '--quick-generate-key',
                           'Rehearsal <rehearsal@example.invalid>', 'default', 'default', '1d'],
                          ['gradlew', 'publishToMavenLocal', f'-Dmaven.repo.local={self.temp}/jars', '--no-daemon']],
                         jars.calls)
        self.assertEqual({'deployment': ''}, jars.outputs)

        image = self.run_job('stage-image', context(rehearsal='true'))
        self.assertEqual(0, image.status, image.printed)
        self.assertEqual([['docker', 'buildx', 'build', '--platform', 'linux/amd64', '--provenance=false',
                           '--load', '--tag', 'sirix-rehearsal:latest', '.'],
                          ['docker', 'save', '--output', f'{self.temp}/image.tar', 'sirix-rehearsal:latest']],
                         image.calls)
        self.assertEqual({'digest': ''}, image.outputs)

    def test_only_the_chosen_artifact_is_broken(self):
        step = next(step for step in steps('native') if 'break-artifact.sh' in step.get('run', ''))
        for identifier in ['cli', 'rest']:
            where = {'matrix': {'id': identifier}}
            self.assertTrue(enabled(step, context(rehearsal='true', broken=identifier, **where)))
            self.assertFalse(enabled(step, context(rehearsal='true', broken='image', **where)))
            self.assertFalse(enabled(step, context(broken=identifier, **where)))

        image = self.run_job('stage-image', context(rehearsal='true', broken='image'))
        self.assertEqual(0, image.status, image.printed)
        rebuilt = [call for call in image.calls if call[:2] == ['docker', 'build']]
        self.assertEqual([['docker', 'build', '--quiet', '--tag', 'sirix-rehearsal:latest']],
                         [call[:5] for call in rebuilt])

        jars = self.run_job('stage-jars', context(rehearsal='true', broken='jars'))
        self.assertEqual(0, jars.status, jars.printed)
        staged = self.temp / f'jars/io/sirix/sirix-query/{VERSION}/sirix-query-{VERSION}.jar'
        self.assertEqual(['rehearsal'], zipfile.ZipFile(staged).namelist())

    def test_no_credential_is_read_in_a_rehearsal(self):
        rehearsal = context(rehearsal='true')
        reading = [f'{name}: {step["name"]}' for name, job in JOBS.items() for step in steps(name)
                   if secrets_of(step) - {'GITHUB_TOKEN'} and enabled(job, rehearsal) and enabled(step, rehearsal)]
        self.assertEqual([], reading)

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
        self.assertEqual((0, {'version': VERSION}), run_step(run, RELEASE_TAG=f'sirix-{VERSION}')[:2])
        for tag in ['sirix-0.0.1', VERSION, '']:
            self.assertEqual((1, {}), run_step(run, RELEASE_TAG=tag)[:2])


if __name__ == '__main__':
    unittest.main()
