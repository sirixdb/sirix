#!/usr/bin/env python3
"""Which jobs of `gradle.yml` a pull request can affect, and what became of each (CONV-501, CONV-502).

`plan` compares the checked-out revision with the merge base of the pull request and says for
every job whether it runs and why. `verdict` compares that plan with what GitHub reports for the
jobs, so that a job left out by the rule, a job that passed and a job nobody judged stay three
different things. The rule and its error cases: spec/CONV-conventions.md; how to read the result:
docs/VERIFICATION.md#which-jobs-a-pull-request-runs. Standard library only.
"""

import argparse
import json
import os
import re
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

PULL_REQUEST, DEPLOYING, NOT_PULL_REQUEST = 'pull_request', 'push or schedule', 'not pull_request'


@dataclass(frozen=True)
class Job:
    """A job of the workflow: its check names, the modules it tests, and when it exists at all.

    `modules` is None for a job every change can affect. `event` names the only events a job runs
    for, `sonar` a job that needs the analysis secrets, `mutation` one that judges mutants, `divided`
    one that exists only for a divided analysis (CONV-207), and `code` one that text cannot affect.
    """

    checks: tuple
    modules: tuple | None = None
    event: str | None = None
    sonar: bool = False
    mutation: bool = False
    divided: bool = False
    code: bool = False
    inputs: tuple = ()


def platform_checks(systems, lanes):
    return tuple(f'Cross-platform tests ({system} / {lane})' for system in systems for lane in lanes)


QUERY_MODULES = ('sirix-query', 'sirix-kotlin-api', 'sirix-kotlin-cli')
JOBS = {
    'Build': Job(('Compile and package',)),
    'TestCore': Job(tuple(f'Test sirix-core ({lane})'
                          for lane in ('hot-property', 'remaining-index', 'storage', 'non-index')),
                    modules=('sirix-core',)),
    'TestQuery': Job(('Test query, Kotlin, and PIT tooling',),
                     modules=QUERY_MODULES + ('sirix-mcp', 'sirix-rest-api', 'sirix-benchmarks',
                                              'sirix-pit-changed-lines', 'sirix-api-manifest'),
                     inputs=('docs/VERIFICATION.md', '.github/scripts/work_budget_selection.py',
                             '.github/scripts/work-budget-selection.gradle',
                             '.github/scripts/work_budget_inventory.json')),
    'PythonTooling': Job(('Python mutation tooling',)),
    'ChangelogFragments': Job(('Changelog fragments',), event=PULL_REQUEST),
    'FrozenCorpus': Job(('Frozen format corpus',), event=PULL_REQUEST),
    'PrivateText': Job(('Private text gate',), event=PULL_REQUEST),
    'EvidenceManifest': Job(('Evidence manifest',), event=PULL_REQUEST),
    'SpecTrace': Job(('Specification traceability',)),
    'BenchTooling': Job(('Benchmark protocol tooling',)),
    'MutationTesting': Job(('PIT changed-source mutation testing',), event=PULL_REQUEST,
                           mutation=True),
    'MutationTestingRest': Job(('PIT changed-source mutation testing (REST with Keycloak)',),
                               event=PULL_REQUEST, mutation=True),
    'MutationParts': Job(('PIT analysis of a divided change',), event=PULL_REQUEST, mutation=True,
                         divided=True),
    'Sonar': Job(('Run Sonarqube',), sonar=True, code=True),
    'FirstProgram': Job(('First program (Maven and Gradle)',),
                        modules=('sirix-core', 'sirix-query'),
                        inputs=('tests/examples/first-program.sh',
                                *(f'docs/examples/first-program/{name}' for name in
                                  ('build.gradle.kts', 'settings.gradle.kts', 'pom.xml', 'gradlew',
                                   'gradle/wrapper/gradle-wrapper.jar',
                                   'gradle/wrapper/gradle-wrapper.properties',
                                   'src/main/java/LawHistory.java', 'src/main/java/LawInForce.java',
                                   'src/main/java/OrderHistory.java')))),
    'TestPlatformsCore': Job(platform_checks(('windows-latest', 'ubuntu-24.04-arm'),
                                             ('core-index', 'core-non-index'))
                             + platform_checks(('macos-latest',), ('core-non-index',)),
                             modules=('sirix-core',)),
    'TestPlatformsQuery': Job(platform_checks(('windows-latest', 'ubuntu-24.04-arm'), ('query',)),
                              modules=QUERY_MODULES),
    'TestPlatformsMacOS': Job(platform_checks(('macos-latest',), ('core-index', 'query')),
                              modules=('sirix-core',) + QUERY_MODULES, event=NOT_PULL_REQUEST),
    'TestRestApi': Job(('Test sirix-rest-api + Python client',), modules=('sirix-rest-api',),
                       inputs=('tests/release/smoke.sh', 'tests/release/free-port.sh',
                               'tests/release/smoke-jars.sh')),
    'NativeImageTest': Job(tuple(f'Native Image ({module})' for module in
                                 ('sirix-query', 'sirix-kotlin-cli', 'sirix-rest-api')),
                           modules=('sirix-query', 'sirix-kotlin-cli', 'sirix-rest-api'),
                           inputs=('tests/native/check_executable.py',
                                   'tests/native/test_check_executable.py',
                                   'tests/native/cpu_features.py')),
    'Deploy': Job(('Deploy to OSSRH and Docker Hub',), event=DEPLOYING),
}

# The two closed lists of CONV-501. A path in neither, and in no built module, affects every job.
TEXT = re.compile(r'[^/]+\.(?:md|png|svg)|LICENSE|DCO|(?:docs|images|changelog\.d)/.+'
                  r'|spec/(?!tools/).+'
                  r'|\.github/(?:evidence/.+|ISSUE_TEMPLATE/.+|pull_request_template\.md'
                  r'|CODEOWNERS|FUNDING\.yml)')
TOOLING = re.compile(r'\.github/(?:scripts/(?!ci_scope\.py$).+|workflows/(?!gradle\.yml$).+'
                     r'|private-text-(?:terms|allowlist)\.txt|dependabot\.yml|config\.yml)'
                     r'|spec/tools/.+|tests/(?:native|release)/.+')
MUTATION_INPUTS = re.compile(r'\.github/(?:scripts/pr_mutation\.py|mutation-[\w-]+\.toml)'
                             r'|spec/tools/spec_trace\.py')
LITERAL = re.compile(r'"([^"\n]+)"|\'([^\'\n]+)\'')
# A module's tests and tasks start in its own directory, so a source reaches a file outside it only
# by going up. A source without such a step names no repository path, whatever its messages say.
GOES_UP = re.compile(r'getParent\b|\.parent\b|[\'"/]\.\.[\'"/]|(?i:root_?(?:dir|project)|repo\w*root)')
LISTS_DIRECTORY = re.compile(r'Files\.(?:walk|list|find|newDirectoryStream)|listFiles|walkTopDown'
                             r'|walkBottomUp|fileTree')
SOURCE_SUFFIXES = ('.java', '.kt', '.kts', '.gradle')


def git(root, *arguments):
    return subprocess.run(('git', '-C', str(root), *arguments), check=True, capture_output=True,
                          text=True, encoding='utf-8').stdout


def changed_paths(root, base):
    """Every path the checked-out revision adds, changes or removes since the merge base."""
    if not re.fullmatch(r'[0-9a-f]{40}', base):
        raise ValueError('--base-sha must be a full commit id')
    merge_base = git(root, 'merge-base', base, 'HEAD').strip()
    listed = git(root, 'diff', '-z', '--name-only', '--no-renames', merge_base, 'HEAD')
    return [path for path in listed.split('\0') if path]


@dataclass(frozen=True)
class Module:
    directory: str
    dependencies: frozenset
    literals: frozenset


def named_paths(root, text):
    """The literals of a source that leaves its module; a named file stands for its directory.

    `resolve("spec").resolve("A.md")` reads one file, so the directory literal is replaced by the
    named files below it, unless the source also lists directories.
    """
    if not GOES_UP.search(text):
        return set()
    literals = {(double or single).strip('/') for double, single in LITERAL.findall(text)}
    if LISTS_DIRECTORY.search(text):
        return literals
    named = set()
    for literal in literals:
        directory = root / literal
        # A top-level directory only; `..` and `.` are steps, not directories.
        inside = directory.rglob('*') if re.fullmatch(r'\w[\w.-]*', literal) else ()
        named |= {path.relative_to(root).as_posix() for path in inside
                  if path.name in literals and path.is_file()} or {literal}
    return named


def read_modules(root):
    """The modules the build includes: directory, project dependencies and the text they name."""
    settings = (root / 'settings.gradle').read_text(encoding='utf-8')
    included = set(re.findall(r"^include\s*\(?\s*'[:]([\w-]+)'", settings, re.MULTILINE))
    directories = dict(re.findall(
        r"^project\('[:]([\w-]+)'\)\.projectDir\s*=\s*file\('([^']+)'\)", settings, re.MULTILINE))
    if not included or included != set(directories):
        raise ValueError('settings.gradle names a project without a literal directory: '
                         + ', '.join(sorted(included ^ set(directories))))
    modules = {}
    for name, directory in directories.items():
        script = (root / directory / 'build.gradle').read_text(encoding='utf-8')
        dependencies = {other for other in included - {name}
                        if re.search(rf"['\"]:{re.escape(other)}['\":]", script)}
        literals = set()
        for source in [root / directory / 'build.gradle', *(root / directory / 'src').rglob('*')]:
            if source.suffix in SOURCE_SUFFIXES and source.is_file():
                literals |= named_paths(root, source.read_text(encoding='utf-8'))
        modules[name] = Module(directory, frozenset(dependencies), frozenset(literals))
    return modules


def closure(modules, names):
    """`names` and every module they depend on, directly or not."""
    found, pending = set(), list(names)
    while pending:
        name = pending.pop()
        if name not in modules:
            raise ValueError(f'the job table names {name}, which settings.gradle does not include')
        if name not in found:
            found.add(name)
            pending.extend(modules[name].dependencies)
    return found


def reads(module, path):
    """Whether a source of the module names the path, or a directory above it, as a literal."""
    parts = path.split('/')
    return any('/'.join(parts[:end]) in module.literals for end in range(1, len(parts) + 1))


def module_of(modules, path):
    for name, module in modules.items():
        if path.startswith(module.directory + '/'):
            return name
    return None


def affected_by(job, path, modules):
    """Why this path can affect the job, or None (CONV-501)."""
    if job.modules is None and not (job.mutation or job.code):
        return 'every change affects it'
    if path in job.inputs:
        return f'{path} is a direct job input'
    owner = module_of(modules, path)
    text = owner is None and TEXT.fullmatch(path)
    if job.modules is not None:
        tested = closure(modules, job.modules)
        reader = next((name for name in sorted(tested) if owner is None
                       and reads(modules[name], path)), None)
        if owner in tested:
            return f'{path} is part of {owner}'
        if reader is not None:
            return f'{reader} reads {path}'
        if owner is not None:
            return None
    elif owner is not None:
        return f'{path} is part of {owner}'
    if text:
        return None
    if TOOLING.fullmatch(path):
        if job.code:
            return f'{path} is code'
        if job.mutation and MUTATION_INPUTS.fullmatch(path):
            return f'{path} is read by the mutation lane'
        return None
    if MUTATION_INPUTS.fullmatch(path):
        return f'{path} is read by the mutation lane' if job.mutation else None
    return f'{path} is outside the closed lists'


def absence(job, event, sonar, divided):
    """Why the job does not exist in this run, whatever the files are, or None."""
    exists = {None: True, PULL_REQUEST: event == PULL_REQUEST,
              NOT_PULL_REQUEST: event != PULL_REQUEST,
              DEPLOYING: event in ('push', 'schedule')}[job.event]
    if not exists:
        return f'runs only for: {job.event}'
    if job.sonar and not sonar:
        return 'the analysis is not enabled for this event'
    if job.divided and not divided:
        return 'one analysis holds the whole change (CONV-207)'
    return None


def decide(event, paths, modules, sonar=False, divided=False):
    """{job: {run, reason}}. Only a pull request leaves a job out because of its files."""
    plan = {}
    for name, job in JOBS.items():
        absent = absence(job, event, sonar, divided)
        if absent:
            plan[name] = {'run': False, 'reason': absent}
        elif event != PULL_REQUEST:
            plan[name] = {'run': True, 'reason': f'every job runs for a {event} event'}
        else:
            cause = next(filter(None, (affected_by(job, path, modules) for path in paths)), None)
            plan[name] = {'run': cause is not None or not paths,
                          'reason': cause or ('no changed path was found' if not paths else
                                              'no changed file can affect it (CONV-501)')}
    return plan


def format_plan(plan):
    lines = ['## Jobs of this run (CONV-501)', '', '| Job | Runs | Why |', '|---|---|---|']
    for name, entry in plan.items():
        reason = entry['reason'].replace('|', '&#124;').replace('<', '&lt;')
        lines.append(f"| {name} | {'yes' if entry['run'] else 'no'} | {reason} |")
    return '\n'.join(lines) + '\n'


PASSED, LEFT_OUT, FAILED, NOT_JUDGED = 'passed', 'left out', 'failed', 'not judged'


def check_names(name, parts):
    if name == 'MutationParts' and parts:
        return tuple(f"PIT analysis of a divided change ({part['lane']} {part['part']})" for part in parts)
    return JOBS[name].checks


def judge(plan, results, advisory=(), individual=None, parts=()):
    """{check: {job, state, reason}} and the checks that fail the verdict (CONV-502)."""
    if set(plan) != set(results) or set(plan) != set(JOBS):
        raise ValueError('the plan, the results and the job table name different jobs: '
                         + ', '.join(sorted((set(plan) ^ set(results)) | (set(plan) ^ set(JOBS)))))
    individual = individual or {}
    checks, failing = {}, []
    for name, entry in plan.items():
        names = check_names(name, parts)
        matrix = len(names) > 1 or name == 'MutationParts'
        for check in names:
            result = (individual.get(check, 'missing') if matrix and entry['run'] else results[name])
            if result == 'skipped' and not entry['run']:
                state, reason = LEFT_OUT, entry['reason']
            elif result == 'success':
                state, reason = PASSED, entry['reason']
            elif result == 'failure':
                state, reason = FAILED, 'see the job'
            else:
                state, reason = NOT_JUDGED, f'planned to run, but GitHub reports {result}'
            checks[check] = {'job': name, 'state': state, 'reason': reason}
            if state in (FAILED, NOT_JUDGED):
                checks[check]['advisory'] = name in advisory
                if name not in advisory:
                    failing.append(check)
    return checks, failing


def format_verdict(checks, failing):
    lines = ['## CI verdict (CONV-502)', '',
             f"{'FAILED' if failing else 'Passed'}. "
             + ', '.join(f'{state}: {sum(value["state"] == state for value in checks.values())}'
                         for state in (PASSED, LEFT_OUT, FAILED, NOT_JUDGED)) + '.', '',
             '| Check | State | Why |', '|---|---|---|']
    for check, value in checks.items():
        note = ' (advisory)' if value.get('advisory') else ''
        reason = value['reason'].replace('|', '&#124;').replace('<', '&lt;')
        lines.append(f"| {check} | {value['state']}{note} | {reason} |")
    return '\n'.join(lines) + '\n'


def append(path, text):
    if path:
        with open(path, 'a', encoding='utf-8') as stream:
            stream.write(text)


def run_plan(args):
    if args.event == PULL_REQUEST:
        paths, modules = changed_paths(args.root, args.base_sha), read_modules(args.root)
    else:
        paths, modules = [], {}
    plan = decide(args.event, paths, modules, args.sonar == 'true',
                  bool(json.loads(args.parts or '[]')))
    print(json.dumps(plan, indent=2))
    append(os.environ.get('GITHUB_OUTPUT'),
           ''.join(f"{name}={'true' if entry['run'] else 'false'}\n" for name, entry in plan.items())
           + f'plan={json.dumps(plan)}\n')
    append(os.environ.get('GITHUB_STEP_SUMMARY'), format_plan(plan))
    return 0


def own_result(need):
    """GitHub's result of a job, or `failure` where the job itself says that its check failed.

    `continue-on-error` can turn a failed job into a success for the jobs that wait for it, so such
    a job reports the outcome of its check in the output `outcome`.
    """
    outcome = need.get('outputs', {}).get('outcome', 'success')
    return 'failure' if need['result'] == 'success' and outcome != 'success' else need['result']


JOB_PAGE_SIZE = 25
JOB_FETCH_SECONDS = 240  # Leave time for checkout, judgment and artifact upload in the five-minute job.


def rate_limited(error):
    return error.code == 429 or (error.code == 403 and (
        'Retry-After' in error.headers or error.headers.get('X-RateLimit-Remaining') == '0'
        or b'secondary rate limit' in error.read().lower()))


def retry_delay(error, attempt, limited):
    delay = 2 ** attempt
    if limited:
        if 'Retry-After' in error.headers:
            delay = max(delay, int(error.headers['Retry-After']))
        elif error.headers.get('X-RateLimit-Remaining') == '0':
            delay = max(delay, int(error.headers['X-RateLimit-Reset']) - time.time())
        else:
            delay *= 60
    return delay


def read_job_page(request, deadline):
    for attempt in range(4):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('job evidence fetch exceeded its time budget')
        limited = False
        try:
            with urlopen(request, timeout=min(10, remaining)) as response:
                return json.load(response)
        except HTTPError as error:
            limited = rate_limited(error)
            if not (500 <= error.code < 600 or limited):
                raise
            failure = error
        except URLError as error:
            if not isinstance(error.reason, TimeoutError):
                raise
            failure = error
        except TimeoutError as error:
            failure = error
        if attempt == 3:
            raise failure
        delay = retry_delay(failure, attempt, limited)
        if time.monotonic() + delay >= deadline:
            raise TimeoutError('job evidence retry exceeds its time budget') from failure
        print(f'ci_scope: retrying job page in {delay}s after {failure}', file=sys.stderr)
        time.sleep(delay)


def fetch_jobs(api, repository, run_id, token):
    """Fetch every attempt, refusing incomplete evidence or a changing total before judgment."""
    deadline = time.monotonic() + JOB_FETCH_SECONDS
    pages, seen = [], set()
    total = None
    fetched = 0
    while total is None or fetched < total:
        page = len(pages) + 1
        request = Request(f'{api}/repos/{repository}/actions/runs/{run_id}/jobs'
                          f'?filter=all&per_page={JOB_PAGE_SIZE}&page={page}',
                          headers={'Authorization': f'Bearer {token}',
                                   'Accept': 'application/vnd.github+json'})
        evidence = read_job_page(request, deadline)
        count, jobs = evidence['total_count'], evidence['jobs']
        if type(count) is not int or count < 0 or (total is not None and count != total):
            raise ValueError('job evidence total_count is invalid or changed between pages')
        total = count
        if len(jobs) != min(JOB_PAGE_SIZE, total - fetched):
            raise ValueError('job evidence page size disagrees with total_count')
        for job in jobs:
            if job['id'] in seen:
                raise ValueError('duplicate job ID in paginated evidence')
            seen.add(job['id'])
        fetched += len(jobs)
        pages.append(evidence)
    return pages


def latest_job_results(pages, run_id, current_attempt, declared_checks):
    if run_id <= 0 or current_attempt <= 0:
        raise ValueError('invalid workflow run identity')
    latest, seen = {}, set()
    for page in pages:
        for job in page['jobs']:
            attempt = job['run_attempt']
            if job['run_id'] != run_id or type(attempt) is not int or not 1 <= attempt <= current_attempt:
                raise ValueError('job evidence is not from an applicable attempt of this run')
            name = job['name']
            # Unexpanded skipped matrix jobs can share a name; they are not check evidence.
            if name not in declared_checks:
                continue
            identity = (name, attempt)
            if identity in seen:
                raise ValueError('duplicate job evidence: ' + name)
            seen.add(identity)
            if name not in latest or attempt > latest[name][0]:
                result = (job.get('conclusion') or 'missing') if job['status'] == 'completed' else 'missing'
                latest[name] = (attempt, result)
    return {name: result for name, (_, result) in latest.items()}


def run_verdict(args):
    plan = json.loads(os.environ.get('PLAN') or 'null')
    results = {name: own_result(need) for name, need in json.loads(os.environ['NEEDS']).items()}
    if plan is None:
        # Without a plan nothing was left out on purpose: every job counts as planned.
        plan = {name: {'run': True, 'reason': 'there is no plan'} for name in JOBS}
    individual = {}
    parts = json.loads(os.environ.get('MUTATION_PARTS') or '[]')
    if args.fetch_jobs or args.jobs:
        pages = (fetch_jobs(os.environ['GITHUB_API_URL'], os.environ['GITHUB_REPOSITORY'],
                            int(os.environ['GITHUB_RUN_ID']), os.environ['GH_TOKEN'])
                 if args.fetch_jobs else json.loads(args.jobs.read_text()))
        individual = latest_job_results(pages,
                                        int(os.environ['GITHUB_RUN_ID']),
                                        int(os.environ['GITHUB_RUN_ATTEMPT']),
                                        {check for name in JOBS for check in check_names(name, parts)})
    checks, failing = judge(plan, results, args.advisory, individual, parts)
    args.output.write_text(json.dumps({'passed': not failing, 'checks': checks}, indent=2) + '\n',
                           encoding='utf-8')
    text = format_verdict(checks, failing)
    print(text)
    append(os.environ.get('GITHUB_STEP_SUMMARY'), text)
    return int(bool(failing))


def main(arguments=None):
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    commands = parser.add_subparsers(dest='command', required=True)
    planning = commands.add_parser('plan', help='decide which jobs run')
    planning.add_argument('--event', required=True)
    planning.add_argument('--base-sha', default='')
    planning.add_argument('--sonar', choices=('true', 'false'), default='false')
    planning.add_argument('--parts', default='', metavar='JSON',
                          help='what `pr_mutation.py parts` printed; empty when it did not run')
    planning.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[2])
    planning.set_defaults(action=run_plan)
    verdict = commands.add_parser('verdict', help='compare the plan with the results in NEEDS')
    verdict.add_argument('--output', type=Path, required=True)
    verdict.add_argument('--advisory', action='append', default=[], choices=sorted(JOBS),
                         help='a job whose failure is reported and does not fail the verdict')
    evidence = verdict.add_mutually_exclusive_group()
    evidence.add_argument('--jobs', type=Path)
    evidence.add_argument('--fetch-jobs', action='store_true')
    verdict.set_defaults(action=run_verdict)
    args = parser.parse_args(arguments)
    try:
        return args.action(args)
    except (ValueError, KeyError, OSError, subprocess.CalledProcessError) as error:
        print(f'ci_scope: {error}', file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
