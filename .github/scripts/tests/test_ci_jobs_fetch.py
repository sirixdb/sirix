"""CONV-502: acquire complete evidence before judging any attempt."""
import io
import json
import os
import tempfile
import sys
import unittest
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import ci_scope


class FetchJobsTest(unittest.TestCase):
    def fetch(self, failures=(), total=222, shorten=False, change=False, duplicate=False):
        jobs = [{'id': i, 'run_id': 42, 'run_attempt': i // 37 + 1,
                 'name': f'check {i % 37}', 'status': 'completed', 'conclusion': 'success'}
                for i in range(total)]
        calls, pauses = [], []
        errors = dict(failures)

        def respond(request, timeout):
            url = urlsplit(request.full_url)
            self.assertEqual(url.path, '/repos/sirixdb/sirix/actions/runs/42/jobs')
            self.assertEqual(request.get_header('Authorization'), 'Bearer token')
            query = parse_qs(url.query)
            self.assertEqual(query['filter'], ['all'])
            size, page = int(query['per_page'][0]), int(query['page'][0])
            self.assertLess(size, 100)
            self.assertGreater(timeout, 0)
            calls.append(page)
            error = errors.get(len(calls))
            if error:
                raise error
            # If the server's reported count changes, the revised list can still
            # have individually plausible page sizes. It is not a stable snapshot.
            count = total - int(change and page > 1)
            items = jobs[(page - 1) * size:min(page * size, count)]
            if duplicate and page == 2:
                items[0] = jobs[0]
            return io.BytesIO(json.dumps({'total_count': count,
                                          'jobs': [] if shorten and page > 1 else items}).encode())

        with patch.object(ci_scope, 'urlopen', side_effect=respond), \
                patch.object(ci_scope.time, 'sleep', side_effect=pauses.append):
            self.calls, self.pauses = calls, pauses
            return ci_scope.fetch_jobs('https://api.github.com', 'sirixdb/sirix', 42, 'token')

    def http(self, code, headers=None, body=b''):
        return HTTPError('https://api.github.com', code, 'test', headers or {}, io.BytesIO(body))

    def test_all_222_jobs_across_attempts(self):
        pages = self.fetch()
        self.assertEqual([job['id'] for page in pages for job in page['jobs']], list(range(222)))
        self.assertEqual(ci_scope.latest_job_results(pages, 42, 6, {'check 0'}), {'check 0': 'success'})

    def test_first_and_later_page_retry(self):
        for failure in (1, 3):
            with self.subTest(failure=failure):
                pages = self.fetch([(failure, self.http(502))])
                self.assertEqual(sum(len(page['jobs']) for page in pages), 222)
                self.assertEqual(self.calls[failure - 1:failure + 1], [failure, failure])
                self.assertEqual(len(self.pauses), 1)

    def test_retry_exhausted(self):
        with self.assertRaises(OSError):
            self.fetch([(i, self.http(503)) for i in range(1, 10)])
        self.assertEqual(self.calls, [1] * 4)
        self.assertEqual(self.pauses, [1, 2, 4])

    def test_timeout_and_rate_limits(self):
        for error in (TimeoutError(), URLError(TimeoutError()), self.http(429),
                      self.http(403, {'Retry-After': '3'}), self.http(403, body=b'secondary rate limit')):
            with self.subTest(error=error):
                self.assertEqual(sum(len(p['jobs']) for p in self.fetch([(1, error)])), 222)
                self.assertGreaterEqual(self.pauses[0], 1)

    def test_primary_rate_limit_waits_for_reset(self):
        with patch.object(ci_scope.time, 'time', return_value=100):
            self.fetch([(1, self.http(403, {'X-RateLimit-Remaining': '0', 'X-RateLimit-Reset': '110'}))])
        self.assertEqual(self.pauses, [10])

    def test_permanent_error_is_not_retried(self):
        for code in (401, 403, 404):
            with self.subTest(code=code), self.assertRaises(OSError):
                self.fetch([(1, self.http(code))])
            self.assertEqual(self.calls, [1])

    def test_early_end_and_changing_count_fail(self):
        for options in ({'shorten': True}, {'change': True}, {'duplicate': True}):
            with self.subTest(options=options), self.assertRaises(ValueError):
                self.fetch(**options)

    def test_empty_and_exact_page_counts(self):
        for total in (0, 25, 50):
            with self.subTest(total=total):
                self.assertEqual(sum(len(p['jobs']) for p in self.fetch(total=total)), total)

    def test_rate_limit_wait_cannot_exceed_budget(self):
        with self.assertRaises(TimeoutError):
            self.fetch([(1, self.http(429, {'Retry-After': '300'}))])
        self.assertEqual(self.calls, [1])
        self.assertEqual(self.pauses, [])

    def test_verdict_refuses_unavailable_evidence(self):
        plan = {name: {'run': False, 'reason': 'fixture'} for name in ci_scope.JOBS}
        needs = {name: {'result': 'skipped'} for name in plan}
        with tempfile.TemporaryDirectory() as temp, patch.dict(os.environ, {
                'PLAN': json.dumps(plan), 'NEEDS': json.dumps(needs), 'GITHUB_API_URL': 'https://api.github.com',
                'GITHUB_REPOSITORY': 'sirixdb/sirix', 'GITHUB_RUN_ID': '42', 'GITHUB_RUN_ATTEMPT': '6',
                'GH_TOKEN': 'token', 'GITHUB_STEP_SUMMARY': ''}), \
                patch.object(ci_scope, 'urlopen', side_effect=self.http(404)):
            output = Path(temp) / 'verdict.json'
            code = ci_scope.main(['verdict', '--fetch-jobs', '--output', str(output)])
            self.assertEqual(code, 2)
            self.assertFalse(output.exists())
