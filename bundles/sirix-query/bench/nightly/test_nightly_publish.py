#!/usr/bin/env python3
"""Behaviour tests of the branch publisher (nightly_publish.py) against a local bare repository."""

from __future__ import annotations

import contextlib
import datetime
import hashlib
import io
import json
import os
import shutil
import subprocess
import urllib.error
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "common"))

import bench_ledger  # noqa: E402
import bench_trend  # noqa: E402
import nightly_publish  # noqa: E402
from nightly_publish import PublishError  # noqa: E402

UTC = datetime.timezone.utc
EVENING = datetime.datetime(2026, 12, 24, 20, 17, tzinfo=UTC)  # Thursday 21:17 Berlin
MIDDAY = datetime.datetime(2026, 12, 24, 10, 0, tzinfo=UTC)  # Thursday 11:00 Berlin
GOOD_CONTEXT = {"GITHUB_REPOSITORY": "sirixdb/sirix", "GITHUB_EVENT_NAME": "schedule", "GITHUB_REF": "refs/heads/main"}
# Recorded ledgers of one benchmark (NodeReferencesMergeBenchmark.mergeAdoptingBitmap) and every run row:
# the nightly-data branch on 2026-12-06 and the ledger files of the artifacts of the two nights the window
# deferred, 2026-11-30 (run 46337760679) and 2026-12-01 (run 46615953445), both lost from the branch.
FIXTURES = Path(__file__).resolve().parent / "fixtures"
PUBLISHED = FIXTURES / "ledger-published-2026-12-06.jsonl"
DEFERRED = {"2026-11-30": FIXTURES / "artifact-ledger-2026-11-30.jsonl", "2026-12-01": FIXTURES / "artifact-ledger-2026-12-01.jsonl"}
DEFERRED_RUNS = {"2026-11-30": "20261130T015742Z-3d93b262", "2026-12-01": "20261201T092451Z-35adef66"}


def git(*arguments: str, cwd: Path | None = None) -> str:
    return subprocess.run(["git", *arguments], cwd=cwd, capture_output=True, text=True, check=True).stdout


class PublishTestCase(unittest.TestCase):

    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.base = Path(directory.name)
        self.remote = str(self.base / "remote.git")
        git("init", "--quiet", "--bare", "--initial-branch", "main", self.remote)

    def show(self, branch: str, name: str) -> str:
        return git("--git-dir", self.remote, "show", f"{branch}:{name}")

    def commits(self, branch: str) -> int:
        return int(git("--git-dir", self.remote, "rev-list", "--count", branch).strip())

    def ledger(self, text: str) -> Path:
        path = self.base / "ledger.jsonl"
        path.write_text(text, encoding="utf-8")
        return path


    def site(self, text: str) -> Path:
        site = self.base / "site"
        site.mkdir(exist_ok=True)
        (site / "index.html").write_text(text, encoding="utf-8")
        (site / ".nojekyll").write_text("", encoding="utf-8")
        return site


class DataBranchTest(PublishTestCase):

    def test_a_missing_branch_pulls_as_an_empty_ledger(self) -> None:
        destination = self.base / "pulled" / "ledger.jsonl"
        self.assertFalse(nightly_publish.pull_data(self.remote, "nightly-data", destination))
        self.assertEqual("", destination.read_text(encoding="utf-8"))

    def test_the_first_push_creates_the_branch_with_the_ledger_and_a_note(self) -> None:
        self.assertTrue(nightly_publish.push_data(self.remote, "nightly-data", self.ledger("a\n"), "2026-12-24", now=EVENING))
        self.assertEqual("a\n", self.show("nightly-data", "ledger.jsonl"))
        self.assertIn("append-only", self.show("nightly-data", "README.md"))

    def test_each_night_is_one_commit_and_the_ledger_only_grows(self) -> None:
        nightly_publish.push_data(self.remote, "nightly-data", self.ledger("a\n"), "2026-12-24", now=EVENING)
        nightly_publish.push_data(self.remote, "nightly-data", self.ledger("a\nb\n"), "2026-12-25", now=EVENING)
        self.assertEqual("a\nb\n", self.show("nightly-data", "ledger.jsonl"))
        self.assertEqual(2, self.commits("nightly-data"))
        self.assertIn("nightly: ledger of 2026-12-25", git("--git-dir", self.remote, "log", "-1", "--format=%s", "nightly-data"))

    def test_an_unchanged_ledger_stores_nothing(self) -> None:
        nightly_publish.push_data(self.remote, "nightly-data", self.ledger("a\n"), "2026-12-24", now=EVENING)
        self.assertFalse(nightly_publish.push_data(self.remote, "nightly-data", self.ledger("a\n"), "2026-12-25", now=EVENING))
        self.assertEqual(1, self.commits("nightly-data"))

    def test_a_rewritten_or_shortened_ledger_is_refused(self) -> None:
        nightly_publish.push_data(self.remote, "nightly-data", self.ledger("a\nb\n"), "2026-12-24", now=EVENING)
        for text in ("a\nX\n", "a\n", "", "Xa\nb\n"):
            with self.subTest(text), self.assertRaises(PublishError) as caught:
                nightly_publish.push_data(self.remote, "nightly-data", self.ledger(text), "2026-12-25", now=EVENING)
            self.assertIn("append-only", str(caught.exception))
        self.assertEqual("a\nb\n", self.show("nightly-data", "ledger.jsonl"))

    def test_the_ledger_pulled_back_is_the_ledger_pushed(self) -> None:
        nightly_publish.push_data(self.remote, "nightly-data", self.ledger("a\nb\n"), "2026-12-24", now=EVENING)
        destination = self.base / "back.jsonl"
        self.assertTrue(nightly_publish.pull_data(self.remote, "nightly-data", destination))
        self.assertEqual("a\nb\n", destination.read_text(encoding="utf-8"))

    def test_nothing_is_pushed_inside_the_reserved_window_or_just_before_it(self) -> None:
        for now in (MIDDAY, datetime.datetime(2026, 12, 25, 2, 50, tzinfo=UTC)):  # 11:00 and Friday 03:50 Berlin
            with self.subTest(now.isoformat()), self.assertRaises(PublishError) as caught:
                nightly_publish.push_data(self.remote, "nightly-data", self.ledger("a\n"), "2026-12-24", now=now)
            self.assertIn("refused: reserved", str(caught.exception))
        self.assertEqual("", git("--git-dir", self.remote, "branch", "--list", "nightly-data"))

    def test_a_missing_ledger_file_is_an_error(self) -> None:
        with self.assertRaises(PublishError):
            nightly_publish.push_data(self.remote, "nightly-data", self.base / "none", "2026-12-24", now=EVENING)


class PagesBranchTest(PublishTestCase):

    def test_the_pages_branch_is_one_commit_that_every_night_replaces(self) -> None:
        nightly_publish.push_pages(self.remote, "gh-pages", self.site("<p>one</p>"), ledger=self.ledger("a\n"), now=EVENING)
        nightly_publish.push_pages(self.remote, "gh-pages", self.site("<p>two</p>"), ledger=self.ledger("a\nb\n"), now=EVENING)
        self.assertEqual("<p>two</p>", self.show("gh-pages", "index.html"))
        self.assertEqual(1, self.commits("gh-pages"))

    def test_the_window_guard_applies_to_the_dashboard_too(self) -> None:
        with self.assertRaises(PublishError):
            nightly_publish.push_pages(self.remote, "gh-pages", self.site("x"), ledger=self.ledger("a\n"), now=MIDDAY)

    def test_a_dashboard_cannot_be_pushed_when_the_window_changes_during_preparation(self) -> None:
        # Model an allowed first check followed by a clock crossing the margin before the push.
        with mock.patch.object(nightly_publish.nightly_window, "verdict",
                               side_effect=[(True, "open"), (False, "reserved")]):
            with self.assertRaisesRegex(PublishError, "pushing the dashboard refused"):
                nightly_publish.push_pages(self.remote, "gh-pages", self.site("new"),
                                           ledger=self.ledger("a\n"))
        self.assertEqual("", git("--git-dir", self.remote, "for-each-ref", "refs/heads/gh-pages"))

    def test_a_directory_without_a_page_is_refused(self) -> None:
        with self.assertRaises(PublishError):
            nightly_publish.push_pages(self.remote, "gh-pages", self.base, ledger=self.ledger("a\n"), now=EVENING)


class PublicationDecisionTest(PublishTestCase):
    """A ledger push is not proof of a dashboard push (CONV-303, CONV-304 Window)."""

    def needed(self, ledger: Path, *extra: str) -> tuple[int, str]:
        output = io.StringIO()
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
            code = nightly_publish.main([
                "publication-needed", "--remote", self.remote, "--ledger", str(ledger), *extra
            ])
        return code, output.getvalue()

    def test_empty_history_needs_no_dashboard(self) -> None:
        self.assertEqual((0, "false\n"), self.needed(self.ledger("")))
        self.assertEqual((0, "false\n"), self.needed(self.ledger(""), "--force"))

    def test_the_first_dashboard_is_needed_and_legacy_pages_are_stale(self) -> None:
        ledger = self.ledger("a\n")
        self.assertEqual((0, "true\n"), self.needed(ledger))
        # Simulate gh-pages as generated before the digest was introduced.
        site = self.site("legacy dashboard")
        git("init", "--quiet", "--initial-branch", "gh-pages", str(site))
        git("add", "--all", cwd=site)
        git("-c", "user.name=test", "-c", "user.email=test@example.com", "commit", "-m", "legacy", cwd=site)
        git("push", self.remote, "HEAD:refs/heads/gh-pages", cwd=site)
        self.assertEqual((0, "true\n"), self.needed(ledger))

    def test_an_interrupted_publication_is_retried_even_without_new_pending_runs(self) -> None:
        ledger = self.ledger("a\n")
        nightly_publish.push_data(self.remote, "nightly-data", ledger, "2026-12-09", now=EVENING)
        nightly_publish.push_pages(self.remote, "gh-pages", self.site("Dec 9"), ledger=ledger, now=EVENING)
        self.assertEqual((0, "false\n"), self.needed(ledger))
        self.assertEqual((0, "true\n"), self.needed(ledger, "--force"))
        ledger = self.ledger("a\nb\n")
        nightly_publish.push_data(self.remote, "nightly-data", ledger, "2026-12-10", now=EVENING)
        # A later retry pulled this already-published ledger; the artifact has nothing new to append.
        self.assertEqual((0, "true\n"), self.needed(ledger))
        nightly_publish.push_pages(self.remote, "gh-pages", self.site("Dec 10"), ledger=ledger, now=EVENING)
        self.assertEqual((0, "false\n"), self.needed(ledger))
        self.assertEqual("Dec 10", self.show("gh-pages", "index.html"))
        self.assertEqual(hashlib.sha256(b"a\nb\n").hexdigest() + "\n",
                         self.show("gh-pages", "ledger.sha256"))
        self.assertEqual((0, "true\n"), self.needed(self.ledger("a\nc\n")))

    def test_a_remote_that_cannot_be_read_is_an_error_not_a_noop(self) -> None:
        self.remote = str(self.base / "missing.git")
        code, output = self.needed(self.ledger("a\n"))
        self.assertEqual(2, code)
        self.assertIn("git ls-remote", output)

    def test_missing_ledger_is_an_error_not_a_noop(self) -> None:
        code, output = self.needed(self.base / "missing")
        self.assertEqual(2, code)
        self.assertIn("not a ledger file", output)


class CommandLineTest(PublishTestCase):

    def run_main(self, *arguments: str, environment: dict[str, str] | None = None) -> tuple[int, str]:
        out = io.StringIO()
        with mock.patch.dict(os.environ, environment if environment is not None else GOOD_CONTEXT), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            return nightly_publish.main(list(arguments)), out.getvalue()

    def test_a_push_needs_the_canonical_publishing_context(self) -> None:
        arguments = ["push-data", "--remote", self.remote, "--ledger", str(self.ledger("a\n")), "--night", "2026-12-24",
                     "--canonical", "sirixdb/sirix", "--now", EVENING.isoformat()]  # fmt: skip
        self.assertEqual(0, self.run_main(*arguments)[0])
        for bad in (
            {**GOOD_CONTEXT, "GITHUB_REPOSITORY": "someone/sirix"},
            {**GOOD_CONTEXT, "GITHUB_REF": "refs/heads/topic"},
            {**GOOD_CONTEXT, "GITHUB_EVENT_NAME": "pull_request"},
        ):
            code, text = self.run_main(*arguments[:-2], "--now", EVENING.isoformat(), environment=bad)
            self.assertEqual(nightly_publish.nightly_window.REFUSED, code, text)

    def test_the_window_makes_the_command_exit_three(self) -> None:
        code, text = self.run_main(
            "push-data", "--remote", self.remote, "--ledger", str(self.ledger("a\n")), "--night", "2026-12-24",
            "--canonical", "sirixdb/sirix", "--now", MIDDAY.isoformat(),
        )  # fmt: skip
        self.assertEqual(3, code)
        self.assertIn("reserved", text)

    def test_pull_needs_no_context_because_it_publishes_nothing(self) -> None:
        code, _text = self.run_main("pull-data", "--remote", self.remote, "--dest", str(self.base / "l.jsonl"), environment={})
        self.assertEqual(0, code)

    def test_the_token_reaches_git_as_a_header_and_never_a_file(self) -> None:
        captured: list[list[str]] = []
        real = subprocess.run

        def spy(command: list[str], *args: object, **kwargs: object) -> subprocess.CompletedProcess[str]:
            captured.append(list(command))
            return real(command, *args, **kwargs)  # type: ignore[call-overload]

        with mock.patch.object(nightly_publish.subprocess, "run", side_effect=spy):
            nightly_publish._git(["ls-remote", self.remote], token="s3cret")  # noqa: SLF001
        self.assertTrue(any(arg.startswith("http.extraheader=AUTHORIZATION: basic ") for arg in captured[0]))
        self.assertNotIn("s3cret", " ".join(captured[0]))  # only its base64 form is on the command line


class GuardDetailTest(PublishTestCase):

    def test_the_margin_is_twenty_minutes_before_the_window_opens(self) -> None:
        # Friday 2026-12-25, Berlin = UTC+1. A push starting at 03:39:59 ends before 04:00; one at 03:40:00 would not.
        ok = datetime.datetime(2026, 12, 25, 2, 39, 59, tzinfo=UTC)
        refused = datetime.datetime(2026, 12, 25, 2, 40, 0, tzinfo=UTC)
        self.assertTrue(nightly_publish.push_data(self.remote, "nightly-data", self.ledger("a\n"), "2026-12-24", now=ok))
        with self.assertRaises(PublishError):
            nightly_publish.push_data(self.remote, "nightly-data", self.ledger("a\nb\n"), "2026-12-25", now=refused)

    def test_a_git_failure_is_a_publish_error_that_says_what_failed(self) -> None:
        with self.assertRaises(PublishError) as caught:
            nightly_publish._git(["clone", "--quiet", str(self.base / "no-such-remote"), str(self.base / "x")])  # noqa: SLF001
        self.assertIn("git clone --quiet failed", str(caught.exception))

    def test_a_git_failure_message_is_text_not_bytes(self) -> None:
        with self.assertRaises(PublishError) as caught:
            nightly_publish._git(["clone", "--quiet", str(self.base / "no-such-remote"), str(self.base / "x")])  # noqa: SLF001
        self.assertNotIn("b'", str(caught.exception))

    def test_a_push_to_a_remote_that_refuses_is_an_error(self) -> None:
        refusing = self.base / "refusing.git"
        git("init", "--quiet", "--bare", "--initial-branch", "main", str(refusing))
        hook = refusing / "hooks" / "pre-receive"
        hook.write_text("#!/bin/sh\necho refused by policy >&2\nexit 1\n", encoding="utf-8")
        hook.chmod(0o755)
        with self.assertRaises(PublishError) as caught:
            nightly_publish.push_data(str(refusing), "nightly-data", self.ledger("a\n"), "2026-12-24", now=EVENING)
        self.assertIn("refused by policy", str(caught.exception))

    def test_the_commit_is_authored_by_the_actions_bot(self) -> None:
        nightly_publish.push_data(self.remote, "nightly-data", self.ledger("a\n"), "2026-12-24", now=EVENING)
        author = git("--git-dir", self.remote, "log", "-1", "--format=%an <%ae>", "nightly-data").strip()
        self.assertEqual("github-actions[bot] <41898282+github-actions[bot]@users.noreply.github.com>", author)

    def test_a_pull_creates_the_directories_of_its_destination(self) -> None:
        destination = self.base / "a" / "b" / "ledger.jsonl"
        nightly_publish.pull_data(self.remote, "nightly-data", destination)
        self.assertTrue(destination.is_file())

    def test_the_token_comes_from_the_environment_only_when_set(self) -> None:
        self.assertEqual("t0ken", nightly_publish._token({"NIGHTLY_PUSH_TOKEN": "t0ken"}))  # noqa: SLF001
        self.assertIsNone(nightly_publish._token({"NIGHTLY_PUSH_TOKEN": ""}))  # noqa: SLF001
        self.assertIsNone(nightly_publish._token({}))  # noqa: SLF001


class CommandLineDetailTest(PublishTestCase):

    def run_main(self, *arguments: str) -> tuple[int, str]:
        out = io.StringIO()
        with mock.patch.dict(os.environ, GOOD_CONTEXT), contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            return nightly_publish.main(list(arguments)), out.getvalue()

    def test_the_default_branches_and_the_messages(self) -> None:
        now = ["--now", EVENING.isoformat()]
        ledger = str(self.ledger("a\n"))
        code, text = self.run_main("push-data", "--remote", self.remote, "--ledger", ledger, "--night", "2026-12-24",
                                   "--canonical", "sirixdb/sirix", *now)  # fmt: skip
        self.assertEqual((0, "ledger pushed to nightly-data\n"), (code, text))
        code, text = self.run_main("push-data", "--remote", self.remote, "--ledger", ledger, "--night", "2026-12-25",
                                   "--canonical", "sirixdb/sirix", *now)  # fmt: skip
        self.assertEqual((0, "nothing new to store\n"), (code, text))
        site = self.base / "site"
        site.mkdir()
        (site / "index.html").write_text("<p>x</p>", encoding="utf-8")
        code, text = self.run_main("push-pages", "--remote", self.remote, "--site", str(site), "--ledger", ledger, "--canonical", "sirixdb/sirix", *now)
        self.assertEqual((0, "dashboard pushed to gh-pages\n"), (code, text))
        self.assertEqual("<p>x</p>", self.show("gh-pages", "index.html"))
        destination = self.base / "pulled.jsonl"
        code, text = self.run_main("pull-data", "--remote", self.remote, "--dest", str(destination))
        self.assertEqual((0, f"pulled {destination}\n"), (code, text))
        code, text = self.run_main("pull-data", "--remote", self.remote, "--branch", "none", "--dest", str(destination))
        self.assertEqual((0, f"no such branch; empty ledger at {destination}\n"), (code, text))

    def test_an_error_that_is_not_a_refusal_is_exit_two(self) -> None:
        code, text = self.run_main("push-data", "--remote", self.remote, "--ledger", str(self.base / "none"),
                                   "--night", "2026-12-24", "--canonical", "sirixdb/sirix", "--now", EVENING.isoformat())  # fmt: skip
        self.assertEqual(2, code)
        self.assertIn("is not a ledger file", text)

    def test_the_required_arguments_are_required(self) -> None:
        complete = {
            "push-data": ["--remote", self.remote, "--ledger", "l", "--night", "n", "--canonical", "c"],
            "push-pages": ["--remote", self.remote, "--site", "s", "--ledger", "l", "--canonical", "c"],
            "pull-data": ["--remote", self.remote, "--dest", "d"],
            "publication-needed": ["--remote", self.remote, "--ledger", "l"],
            "gather-pending": ["--ledger", "l", "--pending", "p"],
            "dispatch-site": ["--repository", "o/s", "--workflow", "w.yml", "--ref", "main", "--canonical", "c"],
        }
        for command, arguments in complete.items():
            pairs = list(zip(arguments[::2], arguments[1::2]))
            for index, (name, _value) in enumerate(pairs):
                remaining = [item for k, pair in enumerate(pairs) if k != index for item in pair]
                with self.subTest(command=command, missing=name), self.assertRaises(SystemExit) as caught, \
                        contextlib.redirect_stderr(io.StringIO()):
                    nightly_publish.main([command, *remaining])
                self.assertEqual(2, caught.exception.code)


class PendingNightTest(PublishTestCase):
    """CONV-304 Window: a night whose publication the window refused is published at the next open time."""

    def lines(self, path: Path) -> list[str]:
        return path.read_text(encoding="utf-8").splitlines(keepends=True)

    def artifacts(self, *nights: str) -> Path:
        """A directory laid out as `gh run download` leaves the artifacts of earlier runs."""
        root = self.base / "pending"
        for number, night in enumerate(nights):
            target = root / str(4600 + number) / f"nightly-{night}" / "data" / "ledger.jsonl"
            target.parent.mkdir(parents=True)
            shutil.copyfile(DEFERRED[night], target)
        return root

    def test_a_deferred_night_is_present_in_the_next_published_ledger(self) -> None:
        # Sunday 2026-11-29: the branch holds the nights of 11-28 and 11-29.
        branch = self.ledger("".join(self.lines(DEFERRED["2026-11-30"])[:122]))
        nightly_publish.push_data(self.remote, "nightly-data", branch, "2026-11-29", now=EVENING)
        # Monday 04:05 Berlin: the night of 2026-11-30 is recorded and the window refuses its publication.
        deferred = self.ledger(DEFERRED["2026-11-30"].read_text(encoding="utf-8"))
        monday = datetime.datetime(2026, 11, 30, 3, 5, tzinfo=UTC)
        with self.assertRaises(PublishError):
            nightly_publish.push_data(self.remote, "nightly-data", deferred, "2026-11-30", now=monday)
        # The next run pulls the branch, merges the artifacts of earlier runs and publishes in an open hour.
        pulled = self.base / "next" / "ledger.jsonl"
        nightly_publish.pull_data(self.remote, "nightly-data", pulled)
        merged, skipped = nightly_publish.merge_pending(pulled, nightly_publish.pending_ledgers(self.artifacts("2026-11-30")))
        self.assertEqual((["2026-11-30"], []), (merged, skipped))
        self.assertTrue(nightly_publish.push_data(self.remote, "nightly-data", pulled, "2026-11-30", now=EVENING))
        published = [json.loads(line) for line in self.show("nightly-data", "ledger.jsonl").splitlines()]
        night_rows = [row for row in published if row["run"] == DEFERRED_RUNS["2026-11-30"]]
        self.assertEqual(1 + 60, len(night_rows))  # its run row and 20 processes of three metrics
        self.assertEqual(DEFERRED["2026-11-30"].read_text(encoding="utf-8"), self.show("nightly-data", "ledger.jsonl"))

    def test_the_two_lost_nights_join_the_recorded_history_by_appending_only(self) -> None:
        ledger = self.ledger(PUBLISHED.read_text(encoding="utf-8"))
        before = ledger.read_text(encoding="utf-8")
        merged, skipped = nightly_publish.merge_pending(
            ledger, nightly_publish.pending_ledgers(self.artifacts("2026-12-01", "2026-11-30"))
        )
        self.assertEqual((["2026-11-30", "2026-12-01"], []), (merged, skipped))  # in the order of their runs
        after = ledger.read_text(encoding="utf-8")
        self.assertTrue(after.startswith(before))
        rows = bench_ledger.read_ledger(ledger)
        series = bench_trend.nightly_series(rows)
        (pooled,) = [key for key in series if bench_trend.is_pooled(key)]
        self.assertEqual(
            ["2026-11-28", "2026-11-29", "2026-11-30", "2026-12-01", "2026-12-02", "2026-12-03", "2026-12-05", "2026-12-06"],
            [night.night for night in series[pooled]],
        )
        # The branch takes the result as an append-only extension of what it holds.
        branch = self.base / "branch.jsonl"
        branch.write_text(before, encoding="utf-8")
        nightly_publish.push_data(self.remote, "nightly-data", branch, "2026-12-06", now=EVENING)
        self.assertTrue(nightly_publish.push_data(self.remote, "nightly-data", ledger, "recovered", now=EVENING))

    def test_a_night_carried_on_by_several_later_artifacts_is_merged_once(self) -> None:
        # The run of 2026-11-30 deferred; the run of 2026-12-01 merged it and deferred too, so its artifact
        # carries both nights, and the artifact of 2026-11-30 still exists beside it.
        branch = self.ledger("".join(self.lines(DEFERRED["2026-11-30"])[:122]))
        carried = self.base / "carried.jsonl"
        carried.write_text(
            DEFERRED["2026-11-30"].read_text(encoding="utf-8") + "".join(self.lines(DEFERRED["2026-12-01"])[122:]),
            encoding="utf-8",
        )
        merged, skipped = nightly_publish.merge_pending(branch, [DEFERRED["2026-11-30"], carried])
        self.assertEqual((["2026-11-30", "2026-12-01"], []), (merged, skipped))
        self.assertEqual(122 + 61 + 61, len(self.lines(branch)))
        self.assertEqual(1, sum(1 for row in bench_ledger.read_ledger(branch) if row["run"] == DEFERRED_RUNS["2026-11-30"] and row["kind"] == "run"))

    def test_a_left_out_run_does_not_stop_the_runs_after_it(self) -> None:
        for broken in ("headless", "held"):
            with self.subTest(broken):
                ledger = self.ledger("".join(self.lines(DEFERRED["2026-11-30"])[:122]))
                first = self.base / f"{broken}.jsonl"
                lines = self.lines(DEFERRED["2026-11-30"])[122:]
                if broken == "headless":
                    lines = [line for line in lines if '"kind":"run"' not in line]
                else:  # a run of the night 2026-11-29, which the ledger already holds
                    lines = [line.replace('"night":"2026-11-30"', '"night":"2026-11-29"') for line in lines]
                first.write_text("".join(lines), encoding="utf-8")
                merged, skipped = nightly_publish.merge_pending(ledger, [first, DEFERRED["2026-12-01"]])
                self.assertEqual(["2026-12-01"], merged)  # the later run of 2026-12-01 is still merged
                self.assertEqual(1, len(skipped))

    def test_a_night_already_merged_is_not_merged_again(self) -> None:
        ledger = self.ledger(PUBLISHED.read_text(encoding="utf-8"))
        pending = nightly_publish.pending_ledgers(self.artifacts("2026-11-30", "2026-12-01"))
        nightly_publish.merge_pending(ledger, pending)
        once = ledger.read_text(encoding="utf-8")
        self.assertEqual(([], []), nightly_publish.merge_pending(ledger, pending))
        self.assertEqual(once, ledger.read_text(encoding="utf-8"))

    def test_a_pending_run_of_a_night_the_ledger_already_holds_is_left_out_and_named(self) -> None:
        ledger = self.ledger(PUBLISHED.read_text(encoding="utf-8"))
        before = ledger.read_text(encoding="utf-8")
        other = self.base / "other.jsonl"
        # A second run of the night of 2026-12-06: two runs of one night would make the analysis fail.
        other.write_text(
            "".join(
                line.replace("20261130T015742Z-3d93b262", "20261206T230000Z-0000beef").replace(
                    '"night":"2026-11-30"', '"night":"2026-12-06"'
                )
                for line in self.lines(DEFERRED["2026-11-30"])
            ),
            encoding="utf-8",
        )
        merged, skipped = nightly_publish.merge_pending(ledger, [other])
        self.assertEqual([], merged)
        self.assertEqual(
            ["run 20261206T230000Z-0000beef: night 2026-12-06 is already recorded by run 20261206T014216Z-2d62b05a; left out"],
            skipped,
        )
        self.assertEqual(before, ledger.read_text(encoding="utf-8"))

    def test_of_two_pending_runs_of_one_night_the_earlier_is_kept(self) -> None:
        ledger = self.ledger("".join(self.lines(DEFERRED["2026-11-30"])[:122]))
        later = self.base / "later.jsonl"
        later.write_text(
            DEFERRED["2026-11-30"].read_text(encoding="utf-8").replace("20261130T015742Z-3d93b262", "20261130T235959Z-0000beef"),
            encoding="utf-8",
        )
        merged, skipped = nightly_publish.merge_pending(ledger, [later, DEFERRED["2026-11-30"]])
        self.assertEqual(["2026-11-30"], merged)
        self.assertEqual(1, len(skipped))
        self.assertIn("20261130T235959Z-0000beef", skipped[0])

    def test_a_run_without_its_run_row_is_left_out(self) -> None:
        ledger = self.ledger("".join(self.lines(DEFERRED["2026-11-30"])[:122]))
        headless = self.base / "headless.jsonl"
        headless.write_text("".join(line for line in self.lines(DEFERRED["2026-11-30"])[122:] if '"kind":"run"' not in line), encoding="utf-8")
        merged, skipped = nightly_publish.merge_pending(ledger, [headless])
        self.assertEqual([], merged)
        self.assertEqual(["run 20261130T015742Z-3d93b262: not one nightly run row; left out"], skipped)

    def test_two_artifacts_that_disagree_about_a_row_are_refused(self) -> None:
        ledger = self.ledger("".join(self.lines(DEFERRED["2026-11-30"])[:122]))
        lines = self.lines(DEFERRED["2026-11-30"])
        changed = self.base / "changed.jsonl"
        row = json.loads(lines[-1])
        row["value"] += 1.0
        changed.write_text("".join(lines[:-1]) + json.dumps(row) + "\n", encoding="utf-8")
        with self.assertRaises(PublishError):
            nightly_publish.merge_pending(ledger, [DEFERRED["2026-11-30"], changed])
        self.assertEqual(122, len(self.lines(ledger)))

    def test_a_missing_ledger_starts_empty_and_no_artifact_merges_nothing(self) -> None:
        ledger = self.base / "fresh" / "ledger.jsonl"
        self.assertEqual(([], []), nightly_publish.merge_pending(ledger, []))
        self.assertEqual([], nightly_publish.pending_ledgers(self.base / "no-such-directory"))
        merged, _skipped = nightly_publish.merge_pending(ledger, [DEFERRED["2026-11-30"]])
        self.assertEqual(["2026-11-28", "2026-11-29", "2026-11-30"], merged)

    def test_the_command_merges_a_directory_of_downloaded_artifacts(self) -> None:
        ledger = self.ledger(PUBLISHED.read_text(encoding="utf-8"))
        out = io.StringIO()
        with contextlib.redirect_stdout(out), mock.patch.dict(os.environ, {}, clear=True):
            code = nightly_publish.main(["gather-pending", "--ledger", str(ledger), "--pending", str(self.artifacts("2026-11-30", "2026-12-01"))])
        self.assertEqual((0, "merged 2 pending night(s): 2026-11-30, 2026-12-01\n"), (code, out.getvalue()))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = nightly_publish.main(["gather-pending", "--ledger", str(ledger), "--pending", str(self.base / "pending")])
        self.assertEqual((0, "merged 0 pending night(s)\n"), (code, out.getvalue()))

    def test_the_command_names_a_left_out_run_as_a_warning(self) -> None:
        ledger = self.ledger(PUBLISHED.read_text(encoding="utf-8"))
        other = self.base / "pending" / "1" / "data" / "ledger.jsonl"
        other.parent.mkdir(parents=True)
        other.write_text(DEFERRED["2026-11-30"].read_text(encoding="utf-8").replace('"night":"2026-11-30"', '"night":"2026-12-06"'), encoding="utf-8")
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = nightly_publish.main(["gather-pending", "--ledger", str(ledger), "--pending", str(self.base / "pending")])
        self.assertEqual(0, code)
        self.assertIn("::warning title=Pending run left out::run 20261130T015742Z-3d93b262: night 2026-12-06", out.getvalue())


class FakeResponse:
    def __init__(self, status: int) -> None:
        self.status = status

    def __enter__(self) -> "FakeResponse":
        return self

    def __exit__(self, *_exc: object) -> None:
        return None


class SiteDispatchTest(unittest.TestCase):
    """The maintainer's call 3 (A): after a publish the nightly starts the organisation site's Pages workflow."""

    def setUp(self) -> None:
        self.requests: list[Any] = []

    def opener(self, status: int = 204, error: Exception | None = None) -> Any:
        def open_(request: Any, timeout: float) -> FakeResponse:
            self.requests.append((request, timeout))
            if error is not None:
                raise error
            return FakeResponse(status)

        return open_

    def test_a_token_dispatches_the_workflow_on_its_branch(self) -> None:
        line = nightly_publish.dispatch_site(
            "sirixdb/sirixdb.github.io", "jekyll.yml", "master", token="t0ken", now=EVENING, opener=self.opener()
        )
        self.assertEqual("dispatched sirixdb/sirixdb.github.io jekyll.yml on master", line)
        ((request, timeout),) = self.requests
        self.assertEqual("POST", request.get_method())
        self.assertEqual("https://api.github.com/repos/sirixdb/sirixdb.github.io/actions/workflows/jekyll.yml/dispatches", request.full_url)
        self.assertEqual({"ref": "master"}, json.loads(request.data))
        self.assertEqual("Bearer t0ken", request.get_header("Authorization"))
        self.assertEqual("application/vnd.github+json", request.get_header("Accept"))
        # The request GitHub's REST reference documents: a JSON body, on the API version the call was written for.
        self.assertEqual("application/json", request.get_header("Content-type"))
        self.assertEqual("2022-11-28", request.get_header("X-github-api-version"))
        self.assertEqual(30, timeout)

    def test_without_a_token_nothing_is_sent_and_the_run_is_told_so(self) -> None:
        for token in (None, ""):
            line = nightly_publish.dispatch_site("o/site", "pages.yml", "main", token=token, now=MIDDAY, opener=self.opener())
            self.assertIn("::notice title=Site not dispatched::SIRIX_BOT_SITE_TOKEN is not set", line)
        self.assertEqual([], self.requests)

    def test_a_dispatch_inside_the_window_is_refused_before_anything_is_sent(self) -> None:
        with self.assertRaises(PublishError) as caught:
            nightly_publish.dispatch_site("o/site", "pages.yml", "main", token="t", now=MIDDAY, opener=self.opener())
        self.assertIn("refused: reserved", str(caught.exception))
        self.assertEqual([], self.requests)

    def test_a_refused_or_failed_request_is_an_error_that_names_it(self) -> None:
        cases = (
            (self.opener(error=urllib.error.HTTPError("u", 401, "Unauthorized", None, None)), "HTTP 401 Unauthorized"),
            (self.opener(error=urllib.error.URLError("no route")), "no route"),
            (self.opener(status=200), "HTTP 200, expected 204"),
        )
        for opener, message in cases:
            with self.subTest(message), self.assertRaises(PublishError) as caught:
                nightly_publish.dispatch_site("o/site", "pages.yml", "main", token="t", now=EVENING, opener=opener)
            self.assertIn(message, str(caught.exception))

    def run_main(self, environment: dict[str, str], *extra: str) -> tuple[int, str]:
        out = io.StringIO()
        arguments = ["dispatch-site", "--repository", "o/site", "--workflow", "pages.yml", "--ref", "main",
                     "--canonical", "sirixdb/sirix", "--now", EVENING.isoformat(), *extra]  # fmt: skip
        with mock.patch.dict(os.environ, environment, clear=True), contextlib.redirect_stdout(out), \
                contextlib.redirect_stderr(out):
            return nightly_publish.main(arguments), out.getvalue()

    def test_the_command_without_a_secret_succeeds_and_says_so(self) -> None:
        code, text = self.run_main(GOOD_CONTEXT)
        self.assertEqual(0, code)
        self.assertIn("SIRIX_BOT_SITE_TOKEN is not set", text)

    def test_the_command_reads_the_secret_and_reports_a_failure_as_exit_two(self) -> None:
        with mock.patch.object(nightly_publish.urllib.request, "urlopen", self.opener(error=urllib.error.HTTPError("u", 403, "Forbidden", None, None))):
            code, text = self.run_main({**GOOD_CONTEXT, "SIRIX_BOT_SITE_TOKEN": "t0ken"})
        self.assertEqual(2, code)
        self.assertIn("HTTP 403 Forbidden", text)
        self.assertEqual("Bearer t0ken", self.requests[0][0].get_header("Authorization"))

    def test_the_command_succeeds_on_a_dispatched_workflow(self) -> None:
        with mock.patch.object(nightly_publish.urllib.request, "urlopen", self.opener()):
            code, text = self.run_main({**GOOD_CONTEXT, "SIRIX_BOT_SITE_TOKEN": "t0ken"})
        self.assertEqual((0, "dispatched o/site pages.yml on main\n"), (code, text))

    def test_the_command_judges_the_window_at_the_instant_it_is_given(self) -> None:
        out = io.StringIO()
        arguments = ["dispatch-site", "--repository", "o/site", "--workflow", "pages.yml", "--ref", "main",
                     "--canonical", "sirixdb/sirix", "--now", MIDDAY.isoformat()]  # fmt: skip
        with mock.patch.dict(os.environ, {**GOOD_CONTEXT, "SIRIX_BOT_SITE_TOKEN": "t"}, clear=True), \
                mock.patch.object(nightly_publish.urllib.request, "urlopen", self.opener()), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            code = nightly_publish.main(arguments)
        self.assertEqual(nightly_publish.nightly_window.REFUSED, code, out.getvalue())
        self.assertEqual([], self.requests)

    def test_the_command_needs_the_canonical_publishing_context(self) -> None:
        code, _text = self.run_main({**GOOD_CONTEXT, "GITHUB_REPOSITORY": "someone/sirix", "SIRIX_BOT_SITE_TOKEN": "t"})
        self.assertEqual(nightly_publish.nightly_window.REFUSED, code)
        self.assertEqual([], self.requests)


if __name__ == "__main__":
    unittest.main()
