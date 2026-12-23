#!/usr/bin/env python3
"""Behaviour tests of the reserved-window guard (nightly_window.py) and of the nightly workflow's
schedule against it, across daylight saving time."""

from __future__ import annotations

import contextlib
import datetime
import io
import os
import re
import shlex
import subprocess
import sys
import tempfile
import textwrap
import unittest
import unittest.mock
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parent))

import nightly_window  # noqa: E402
from nightly_window import WindowError, is_reserved, verdict  # noqa: E402

UTC = datetime.timezone.utc
BERLIN = ZoneInfo("Europe/Berlin")
WORKFLOW = Path(__file__).resolve().parents[4] / ".github" / "workflows" / "nightly-bench.yml"
CATCH_UP = WORKFLOW.with_name("nightly-publish.yml")


def utc(text: str) -> datetime.datetime:
    return datetime.datetime.fromisoformat(text).replace(tzinfo=UTC)


def berlin(text: str) -> datetime.datetime:
    return datetime.datetime.fromisoformat(text).replace(tzinfo=BERLIN)


class ReservedTest(unittest.TestCase):

    def test_a_weekday_is_reserved_from_four_until_half_past_five(self) -> None:
        # 2026-11-26 is a Thursday, in winter time (UTC+1).
        cases = {
            "2026-11-26T03:59:59": False,
            "2026-11-26T04:00:00": True,
            "2026-11-26T12:00:00": True,
            "2026-11-26T17:29:59": True,
            "2026-11-26T17:30:00": False,
            "2026-11-26T23:59:59": False,
        }
        for local, expected in cases.items():
            with self.subTest(local):
                self.assertEqual(expected, is_reserved(berlin(local)))

    def test_every_hour_of_every_weekday_and_weekend_day(self) -> None:
        monday = datetime.date(2026, 11, 23)
        for offset in range(7):
            day = monday + datetime.timedelta(days=offset)
            for hour in range(24):
                moment = datetime.datetime.combine(day, datetime.time(hour, 45), BERLIN)
                # At minute 45 the window covers the hours 04 to 16 of a weekday (17:45 is past 17:30).
                expected = offset < 5 and 4 <= hour <= 16
                with self.subTest(day=day.isoformat(), hour=hour):
                    self.assertEqual(expected, is_reserved(moment))

    def test_the_weekend_is_never_reserved(self) -> None:
        for local in ("2026-11-28T04:00:00", "2026-11-28T12:00:00", "2026-11-29T17:00:00"):
            self.assertFalse(is_reserved(berlin(local)), local)

    def test_the_instant_matters_not_the_zone_it_is_written_in(self) -> None:
        # 03:00 UTC is 04:00 in winter and 05:00 in summer Berlin: both reserved. 02:59 UTC is 03:59 in
        # winter (open) and 04:59 in summer (reserved).
        self.assertTrue(is_reserved(utc("2026-11-26T03:00:00")))
        self.assertFalse(is_reserved(utc("2026-11-26T02:59:00")))
        self.assertTrue(is_reserved(utc("2026-07-16T02:00:00")))  # 04:00 CEST, a Thursday
        self.assertFalse(is_reserved(utc("2026-07-16T01:59:00")))  # 03:59 CEST
        self.assertTrue(is_reserved(utc("2026-07-16T15:29:00")))  # 17:29 CEST
        self.assertFalse(is_reserved(utc("2026-07-16T15:30:00")))  # 17:30 CEST
        self.assertTrue(is_reserved(utc("2026-11-26T16:29:00")))  # 17:29 CET
        self.assertFalse(is_reserved(utc("2026-11-26T16:30:00")))  # 17:30 CET

    def test_the_change_of_the_clock_does_not_move_the_window(self) -> None:
        # Sunday 2026-03-29 02:00 CET becomes 03:00 CEST; Monday the 30th is the first summer weekday.
        self.assertFalse(is_reserved(utc("2026-03-30T01:59:00")))  # Monday 03:59 CEST
        self.assertTrue(is_reserved(utc("2026-03-30T02:00:00")))  # Monday 04:00 CEST
        self.assertFalse(is_reserved(utc("2026-03-27T02:59:00")))  # Friday 03:59 CET, the week before
        self.assertTrue(is_reserved(utc("2026-03-27T03:00:00")))
        # Sunday 2026-10-25 03:00 CEST becomes 02:00 CET; Monday the 26th is the first winter weekday.
        self.assertFalse(is_reserved(utc("2026-10-26T02:59:00")))  # Monday 03:59 CET
        self.assertTrue(is_reserved(utc("2026-10-26T03:00:00")))  # Monday 04:00 CET
        # The ambiguous local hour of the autumn change is a Sunday and open either way.
        self.assertFalse(is_reserved(utc("2026-10-25T00:30:00")))
        self.assertFalse(is_reserved(utc("2026-10-25T01:30:00")))

    def test_a_moment_without_a_zone_is_refused(self) -> None:
        with self.assertRaises(WindowError):
            is_reserved(datetime.datetime(2026, 11, 26, 12, 0))


class VerdictTest(unittest.TestCase):

    def test_a_margin_refuses_a_start_that_would_run_into_the_window(self) -> None:
        # Monday 03:50 Berlin (02:50 UTC in winter): open now, reserved ten minutes later.
        now = utc("2026-11-30T02:50:00")
        self.assertTrue(verdict(now)[0])
        self.assertTrue(verdict(now, margin=datetime.timedelta(minutes=9))[0])
        allowed, reason = verdict(now, margin=datetime.timedelta(minutes=11))
        self.assertFalse(allowed)
        self.assertIn("04:00", reason)

    def test_the_longer_of_margin_and_duration_counts(self) -> None:
        now = utc("2026-11-30T02:50:00")
        self.assertFalse(verdict(now, duration=datetime.timedelta(minutes=30))[0])
        self.assertFalse(verdict(now, margin=datetime.timedelta(minutes=5), duration=datetime.timedelta(minutes=30))[0])

    def test_a_span_over_the_whole_window_is_refused_even_when_both_ends_are_open(self) -> None:
        self.assertFalse(verdict(utc("2026-11-26T02:00:00"), duration=datetime.timedelta(hours=20))[0])

    def test_the_reason_names_when_publication_resumes(self) -> None:
        allowed, reason = verdict(utc("2026-11-26T10:00:00"))
        self.assertFalse(allowed)
        self.assertIn("2026-11-26T17:30:00+01:00", reason)

    def test_negative_spans_are_invalid(self) -> None:
        with self.assertRaises(WindowError):
            verdict(utc("2026-11-26T20:00:00"), margin=datetime.timedelta(minutes=-1))

    def test_next_open_is_half_past_five_on_a_weekday_and_the_instant_otherwise(self) -> None:
        self.assertEqual(berlin("2026-11-26T17:30:00"), nightly_window.next_open(utc("2026-11-26T10:00:00")))
        open_moment = utc("2026-11-26T20:00:00")
        self.assertEqual(open_moment, nightly_window.next_open(open_moment))


class NightTest(unittest.TestCase):
    """A run is named by the cron firing it belongs to, however late GitHub starts it."""

    CRON = "17 20 * * *"

    def night(self, start: str, schedule: str | None = CRON) -> str:
        return nightly_window.scheduled_night(utc(start), schedule)

    def test_the_observed_starts_name_the_morning_after_their_firing(self) -> None:
        # (created, firing it belongs to): the runs of 2026-11-29 to 2026-12-06 and their 0.3-19.8 h delays.
        observed = {
            "2026-11-29T01:14:00": "2026-11-28", "2026-11-30T01:55:00": "2026-11-29", "2026-12-01T09:23:00": "2026-11-30",
            "2026-12-02T16:05:00": "2026-12-01", "2026-12-03T20:33:00": "2026-12-03", "2026-12-05T02:25:00": "2026-12-04",
            "2026-12-06T01:40:00": "2026-12-05",
        }  # fmt: skip
        for start, firing in observed.items():
            expected = (datetime.date.fromisoformat(firing) + datetime.timedelta(days=1)).isoformat()
            self.assertEqual(expected, self.night(start), start)

    def test_a_run_twenty_hours_late_and_the_next_nights_run_on_time_name_two_nights(self) -> None:
        late = self.night("2026-12-02T16:17:00")  # the firing of 12-01 20:17, twenty hours late
        on_time = self.night("2026-12-02T20:17:00")  # the firing of 12-02, at once
        self.assertEqual(("2026-12-02", "2026-12-03"), (late, on_time))

    def test_the_firing_minute_itself_belongs_to_the_new_firing(self) -> None:
        self.assertEqual("2026-12-02", self.night("2026-12-02T20:16:59"))
        self.assertEqual("2026-12-03", self.night("2026-12-02T20:17:00"))

    def test_the_rule_cannot_reuse_a_night_the_start_date_rule_gave_the_run_before(self) -> None:
        # Before this rule a run recorded the UTC date it started on. Whatever the delays (under a day),
        # the first run named by its firing never takes the night the last run named by its start took.
        fire = datetime.datetime(2026, 12, 7, 20, 17, tzinfo=UTC)
        for before in range(0, 24 * 60, 37):
            old_night = (fire + datetime.timedelta(minutes=before)).date().isoformat()
            for after in range(0, 24 * 60, 41):
                start = fire + datetime.timedelta(days=1, minutes=after)
                self.assertNotEqual(old_night, nightly_window.scheduled_night(start, self.CRON), (before, after))

    def test_a_manual_dispatch_records_the_date_it_starts_on(self) -> None:
        for schedule in (None, "", "  "):
            self.assertEqual("2026-12-02", self.night("2026-12-02T09:00:00", schedule))
        self.assertEqual("2026-12-02", nightly_window.scheduled_night(berlin("2026-12-02T23:30:00"), None))

    def test_every_time_of_day_is_a_valid_schedule(self) -> None:
        self.assertEqual("2026-12-02", self.night("2026-12-01T23:59:00", "59 23 * * *"))
        self.assertEqual("2026-12-02", self.night("2026-12-01T00:00:00", "0 0 * * *"))

    def test_a_schedule_that_is_not_a_daily_time_is_refused(self) -> None:
        for schedule in ("17 20 * * 1-5", "*/5 * * * *", "60 20 * * *", "17 24 * * *", "nonsense"):
            with self.subTest(schedule), self.assertRaises(WindowError):
                self.night("2026-12-02T09:00:00", schedule)
        with self.assertRaises(WindowError):
            nightly_window.scheduled_night(datetime.datetime(2026, 12, 2, 9, 0), self.CRON)

    def test_the_command_prints_the_night(self) -> None:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = nightly_window.main(["night", "--now", "2026-12-02T16:05:00+00:00", "--schedule", self.CRON])
        self.assertEqual((0, "2026-12-02\n"), (code, out.getvalue()))
        # The workflow takes the night from standard output, so a refusal prints nothing there.
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            self.assertEqual(2, nightly_window.main(["night", "--now", "2026-12-02T16:05:00+00:00", "--schedule", "x"]))
        self.assertEqual("", out.getvalue())
        self.assertIn("--schedule must be a daily cron", err.getvalue())


class PublishContextTest(unittest.TestCase):
    GOOD = {"GITHUB_REPOSITORY": "sirixdb/sirix", "GITHUB_EVENT_NAME": "schedule", "GITHUB_REF": "refs/heads/main"}

    def allowed(self, **changes: str) -> bool:
        return nightly_window.publish_context({**self.GOOD, **changes}, canonical="sirixdb/sirix")[0]

    def test_only_the_canonical_default_branch_on_a_schedule_or_dispatch_publishes(self) -> None:
        self.assertTrue(self.allowed())
        self.assertTrue(self.allowed(GITHUB_EVENT_NAME="workflow_dispatch"))
        self.assertFalse(self.allowed(GITHUB_REPOSITORY="someone/sirix"))
        self.assertFalse(self.allowed(GITHUB_EVENT_NAME="pull_request"))
        self.assertFalse(self.allowed(GITHUB_EVENT_NAME="push"))
        self.assertFalse(self.allowed(GITHUB_REF="refs/heads/topic"))
        self.assertFalse(self.allowed(GITHUB_REF="refs/pull/7/merge"))

    def test_outside_github_actions_nothing_publishes(self) -> None:
        self.assertFalse(nightly_window.publish_context({}, canonical="sirixdb/sirix")[0])


class CommandLineTest(unittest.TestCase):

    def run_main(self, *arguments: str) -> tuple[int, str]:
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            code = nightly_window.main(list(arguments))
        return code, out.getvalue()

    def test_exit_status_tells_open_from_reserved(self) -> None:
        self.assertEqual(0, self.run_main("check", "--now", "2026-11-26T20:17:00+00:00")[0])
        code, text = self.run_main("check", "--now", "2026-11-26T10:00:00+00:00")
        self.assertEqual(nightly_window.REFUSED, code)
        self.assertIn("reserved", text)

    def test_a_deferral_is_a_warning_on_the_run_when_asked_for(self) -> None:
        code, text = self.run_main("check", "--now", "2026-11-30T03:05:00+00:00", "--margin-minutes", "20", "--annotate")
        self.assertEqual(nightly_window.REFUSED, code)
        self.assertIn("::warning title=Publication deferred::reserved: 2026-11-30T04:05:00+01:00", text)
        self.assertIn("published at the next open time", text)
        self.assertNotIn("::warning", self.run_main("check", "--now", "2026-11-30T03:05:00+00:00")[1])
        code, text = self.run_main("check", "--now", "2026-11-30T20:05:00+00:00", "--annotate")
        self.assertEqual(0, code)
        self.assertNotIn("::warning", text)

    def test_a_refused_context_is_a_warning_too_when_asked_for(self) -> None:
        with unittest.mock.patch.dict("os.environ", {"GITHUB_REPOSITORY": "someone/sirix"}, clear=True):
            code, text = self.run_main("check", "--canonical", "sirixdb/sirix", "--annotate")
        self.assertEqual(nightly_window.REFUSED, code)
        self.assertIn("::warning title=Publication deferred::refused: someone/sirix", text)

    def test_a_malformed_or_zoneless_instant_is_exit_two(self) -> None:
        self.assertEqual(2, self.run_main("check", "--now", "yesterday")[0])
        self.assertEqual(2, self.run_main("check", "--now", "2026-11-26T20:17:00")[0])


class WorkflowScheduleTest(unittest.TestCase):
    """The nightly's cron, time limit and publication path against the window, with GitHub's real delays."""

    # Delays GitHub started the 20:17 UTC cron with between 2026-11-28 and 2026-12-06 (5.0, 5.4, 5.6, 6.1,
    # 6.4, 13.1, 19.8 hours, and once 0.3), and every hour up to twenty.
    DELAYS = sorted({*(datetime.timedelta(hours=hours) for hours in range(21)),
                     *(datetime.timedelta(hours=hours) for hours in (0.3, 5.4, 5.6, 6.1, 6.4, 13.1, 19.8))})  # fmt: skip
    # The equal-delay simulation's bound (19.3 hours with the old schedule); not a delivery SLA.
    LONGEST_WAIT = datetime.timedelta(hours=20)

    def setUp(self) -> None:
        self.text = WORKFLOW.read_text(encoding="utf-8")
        cron = re.search(r"cron:\s*'(\d+) (\d+) \* \* \*'", self.text)
        self.assertIsNotNone(cron, "the workflow has a daily cron")
        self.minute, self.hour = int(cron.group(1)), int(cron.group(2))
        limit = re.search(r"timeout-minutes:\s*(\d+)", self.text)
        self.assertIsNotNone(limit)
        self.timeout = datetime.timedelta(minutes=int(limit.group(1)))

    def catch_up_hours(self) -> tuple[int, list[int]]:
        cron = re.search(r"cron:\s*'(\d+) ([\d,]+|\*) \* \* \*'", CATCH_UP.read_text(encoding="utf-8"))
        self.assertIsNotNone(cron, "nightly-publish.yml has a daily cron")
        return int(cron.group(1)), (list(range(24)) if cron.group(2) == "*" else
                                    [int(hour) for hour in cron.group(2).split(",")])

    def test_a_start_up_to_twenty_hours_late_publishes_nothing_inside_the_window_and_loses_nothing(self) -> None:
        # Every day of three years, both clock changes included, and every delay GitHub was seen to use,
        # applied to the nightly and to the evening catch-up runs alike. A run publishes at its end only
        # when the guard allows; otherwise its night waits for the next run that the guard allows, a
        # catch-up run or a later nightly, which merges it from the artifacts.
        catch_minute, catch_hours = self.catch_up_hours()
        margin = datetime.timedelta(minutes=20)
        for delay in self.DELAYS:
            attempts: list[datetime.datetime] = []
            nights: list[tuple[str, datetime.datetime]] = []
            day = datetime.date(2026, 1, 1)
            while day < datetime.date(2029, 1, 8):  # a week of later runs to publish the last nights
                fire = datetime.datetime.combine(day, datetime.time(self.hour, self.minute), UTC)
                start = fire + delay
                for end in (start + datetime.timedelta(minutes=70), start + self.timeout):
                    if day < datetime.date(2029, 1, 1):
                        nights.append((nightly_window.scheduled_night(start, f"{self.minute} {self.hour} * * *"), end))
                    attempts.append(end)
                for hour in catch_hours:
                    attempts.append(datetime.datetime.combine(day, datetime.time(hour, catch_minute), UTC) + delay)
                day += datetime.timedelta(days=1)
            attempts.sort()
            names = [name for name, _end in nights[::2]]
            self.assertEqual(len(names), len(set(names)), f"two runs claim one night at a delay of {delay}")
            index = 0
            for name, end in sorted(nights, key=lambda item: item[1]):
                while attempts[index] < end:
                    index += 1
                published = next(moment for moment in attempts[index:] if verdict(moment, margin=margin)[0])
                # Nothing is published inside the window, nor so close to it that the push runs into it.
                self.assertIsNone(nightly_window.first_reserved(published, published + margin), (delay, name))
                self.assertLessEqual(published - end, self.LONGEST_WAIT, (delay, name, end.isoformat()))

    def test_the_artifact_outlives_the_longest_wait_for_publication(self) -> None:
        retention = re.search(r"retention-days:\s*(\d+)", self.text)
        self.assertIsNotNone(retention)
        self.assertGreater(datetime.timedelta(days=int(retention.group(1))), self.LONGEST_WAIT)

    def test_every_run_merges_the_deferred_nights_before_it_records_and_carries_them_on(self) -> None:
        gather = self.text.index("gather-pending")
        self.assertLess(self.text.index("pull-data"), gather)
        self.assertLess(gather, self.text.index("nightly_run.py"))
        self.assertIn("download-pending.sh", self.text)
        self.assertIn("actions: read", self.text)
        self.assertRegex(self.text, r"\$\{\{ runner\.temp \}\}/data/ledger\.jsonl")  # the merged ledger is in the artifact

    def test_setup_crossing_the_cron_does_not_change_the_night(self) -> None:
        # Run the actual night-resolution shell against the event's creation metadata. A fixture
        # Python launcher simulates the later recorder clock if the shell omits the explicit instant.
        if "- name: Resolve the night" in self.text:
            block = self.text.split("- name: Resolve the night", 1)[1]
            shell = textwrap.dedent(block.split("run: |\n", 1)[1].split("        env:", 1)[0])
        else:
            # Before the fix naming happened in the recorder; exercise the old shell as well
            # so the regression checks the resulting date, not just the existence of a step.
            block = self.text.split("- name: Record the night", 1)[1]
            shell = textwrap.dedent(block.split("run: |\n", 1)[1].split(
                '          python3 "$NIGHTLY_DIR/nightly_run.py"', 1)[0])
        cases = (
            ("2026-12-10T20:16:59Z", "2026-12-10T20:20:00Z", "17 20 * * *", "2026-12-10"),
            ("2026-12-10T20:17:00Z", "2026-12-10T20:20:00Z", "17 20 * * *", "2026-12-11"),
            ("2026-12-10T23:59:00Z", "2026-12-11T00:05:00Z", "", "2026-12-10"),
        )
        for created, record, schedule, expected in cases:
            with self.subTest(created=created, record=record), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                gh = root / "gh"
                gh.write_text('#!/bin/bash\n[ "$2" = repos/sirixdb/sirix/actions/runs/123 ] || exit 1\n'
                              'printf "%s\\n" "$CREATED_AT"\n', encoding="utf-8")
                python = root / "python3"
                python.write_text(
                    '#!/bin/bash\n'
                    'for arg in "$@"; do if [ "$arg" = --now ]; then '
                    f'exec {shlex.quote(sys.executable)} "$@"; fi; done\n'
                    f'exec {shlex.quote(sys.executable)} "$@" --now "$RECORD_AT"\n',
                    encoding="utf-8")
                gh.chmod(0o755)
                python.chmod(0o755)
                result = subprocess.run(["bash", "-e", "-c", shell], capture_output=True, text=True,
                    env={**os.environ, "PATH": f"{root}:{os.environ['PATH']}",
                         "NIGHTLY_DIR": str(Path(__file__).resolve().parent), "SCHEDULE": schedule,
                         "CREATED_AT": created, "RECORD_AT": record,
                         "GITHUB_REPOSITORY": "sirixdb/sirix", "GITHUB_RUN_ID": "123",
                         "GITHUB_OUTPUT": str(root / "output")})
                self.assertEqual(0, result.returncode, result.stderr)
                self.assertEqual(f"night={expected}\n", (root / "output").read_text())
        self.assertIn("NIGHT: ${{ steps.night.outputs.night }}", self.text)
        self.assertIn('--night "$NIGHT"', self.text)

    def test_the_publisher_offers_an_attempt_each_hour_even_if_some_are_dropped(self) -> None:
        # Dec 10: the morning run was deferred and the prior catch-up happened before recording.
        # Lose the first scheduled evening attempt and delay the next by an hour.
        minute, hours = self.catch_up_hours()
        day = datetime.date(2026, 12, 10)
        times = [datetime.datetime.combine(day, datetime.time(hour, minute), UTC) for hour in hours]
        open_at = utc("2026-12-10T16:30:00")
        attempts = [time for time in times if time >= open_at]
        # First attempt lost, second begins an hour late; must still have an evening retry.
        self.assertGreaterEqual(len(attempts), 2)
        self.assertLessEqual(attempts[1] + datetime.timedelta(hours=1) - open_at,
                             datetime.timedelta(hours=3))
        self.assertEqual(list(range(24)), hours)

    def test_the_night_is_named_by_the_cron_firing(self) -> None:
        self.assertIn('nightly_window.py" night --schedule "$SCHEDULE"', self.text)
        self.assertIn("SCHEDULE: ${{ github.event.schedule }}", self.text)
        self.assertNotIn("date -u +%F", self.text)

    def test_publish_step_distinguishes_a_refusal_from_an_error_and_only_deploys_after_both_pushes(self) -> None:
        # Execute the actual publish shell from both workflows, with public actions replaced by a
        # command-line fixture. Check the observable output consumed by the deploy step.
        for workflow in (self.text, CATCH_UP.read_text(encoding="utf-8")):
            block = workflow.split("- name: Publish the ledger and the dashboard", 1)[1]
            shell = block.split("run: |\n", 1)[1].split("        env:", 1)[0]
            shell = textwrap.dedent(shell).replace("${{ steps.night.outputs.night }}", "2026-12-10").replace(
                "${{ steps.record.outputs.night }}", "2026-12-10")
            cases = (
                (0, "", 0, "published=true\n", ["check", "push-data", "push-pages"]),
                (3, "", 0, "published=false\n", ["check"]),
                (2, "", 2, "", ["check"]),
                (0, "push-data", 2, "", ["check", "push-data"]),
                (0, "push-pages", 2, "", ["check", "push-data", "push-pages"]),
            )
            for window_status, fail, expected, published, calls in cases:
                with self.subTest(workflow=workflow.splitlines()[0], window=window_status, fail=fail):
                    with tempfile.TemporaryDirectory() as directory:
                        root = Path(directory)
                        stub = root / "python3"
                        stub.write_text(
                            '#!/bin/bash\n'
                            'echo "$2" >> "$CALLS"\n'
                            'if [ "$2" = check ]; then exit "$WINDOW_STATUS"; fi\n'
                            'if [ "$2" = "$FAIL_COMMAND" ]; then exit 2; fi\n',
                            encoding="utf-8")
                        stub.chmod(0o755)
                        result = subprocess.run(["bash", "-e", "-o", "pipefail", "-c", shell],
                            capture_output=True, text=True, env={
                                **os.environ, "PATH": f"{root}:{os.environ['PATH']}",
                                "CALLS": str(root / "calls"), "WINDOW_STATUS": str(window_status),
                                "FAIL_COMMAND": fail, "NIGHT": "2026-12-10", "GITHUB_OUTPUT": str(root / "output"),
                                "GITHUB_STEP_SUMMARY": str(root / "summary"),
                            })
                        self.assertEqual(expected, result.returncode, result.stderr)
                        output = root / "output"
                        self.assertEqual(published, output.read_text() if output.exists() else "")
                        self.assertEqual(calls, (root / "calls").read_text().splitlines())

    def test_reserved_retries_do_not_download_or_analyse_the_ledger(self) -> None:
        text = CATCH_UP.read_text(encoding="utf-8")
        block = text.split("- name: Check the publication window", 1)[1]
        shell = textwrap.dedent(block.split("run: |\n", 1)[1].split("      - name:", 1)[0])
        for status, expected_code, output in ((0, 0, "open=true\n"), (3, 0, "open=false\n"), (2, 2, "")):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                stub = root / "python3"
                stub.write_text('#!/bin/bash\nexit "$WINDOW_STATUS"\n', encoding="utf-8")
                stub.chmod(0o755)
                result = subprocess.run(["bash", "-e", "-c", shell], capture_output=True, text=True,
                    env={**os.environ, "PATH": f"{root}:{os.environ['PATH']}",
                         "WINDOW_STATUS": str(status), "GITHUB_OUTPUT": str(root / "output")})
                self.assertEqual(expected_code, result.returncode, result.stderr)
                path = root / "output"
                self.assertEqual(output, path.read_text() if path.exists() else "")
        for name in ("Pull the ledger", "Merge the nights earlier runs could not publish",
                     "Check whether the dashboard needs publication"):
            step = text.split(f"- name: {name}\n", 1)[1].split("      - name:", 1)[0]
            self.assertIn("if: steps.window.outputs.open == 'true'", step)

    def test_a_retry_checks_the_dashboard_even_if_gather_has_no_new_nights(self) -> None:
        text = CATCH_UP.read_text(encoding="utf-8")
        self.assertIn("publication-needed", text)
        for name in ("Set up Python 3.12", "Install Apache Otava", "Analyse", "Publish the ledger and the dashboard"):
            step = text.split(f"- name: {name}\n", 1)[1].split("      - name:", 1)[0]
            self.assertIn("if: steps.decision.outputs.needed == 'true'", step)
        self.assertNotIn("steps.gather.outputs.merged", text)
        self.assertIn('if [ "$GITHUB_EVENT_NAME" = workflow_dispatch ]; then', text)
        self.assertIn('force=(--force)', text)

    def test_a_deferred_publication_is_a_warning_and_a_publish_dispatches_the_site(self) -> None:
        for text in (self.text, CATCH_UP.read_text(encoding="utf-8")):
            self.assertRegex(text, r"nightly_window\.py\" check --margin-minutes 20 --canonical \S+ --annotate")
            dispatch = text.index("dispatch-site")
            self.assertLess(text.index("push-pages"), dispatch)
            self.assertIn("SIRIX_BOT_SITE_TOKEN: ${{ steps.site-token.outputs.token }}", text)
            self.assertIn("if: steps.publish.outputs.published == 'true'", text[text.rindex("- name:", 0, dispatch):])
            self.assertIn("SITE_REPOSITORY: sirixdb/sirixdb.github.io", text)

    def test_site_deployment_uses_only_a_short_lived_website_installation_token(self) -> None:
        for text in (self.text, CATCH_UP.read_text(encoding="utf-8")):
            self.assertNotIn("SIRIXDB_IO_DISPATCH_TOKEN", text)
            credential_step = text.split("- name: Check site deployment credentials", 1)[1].split("      - name:", 1)[0]
            self.assertIn("if: steps.publish.outputs.published == 'true'", credential_step)
            self.assertIn("HAS_APP_ID: ${{ secrets.SIRIX_BOT_APP_ID != '' }}", credential_step)
            self.assertIn("HAS_APP_PRIVATE_KEY: ${{ secrets.SIRIX_BOT_PRIVATE_KEY != '' }}", credential_step)
            shell = textwrap.dedent(credential_step.split("run: |\n", 1)[1].split("        env:", 1)[0])
            for has_id, has_key in (("true", "true"), ("true", "false"), ("false", "true"), ("false", "false")):
                with self.subTest(has_id=has_id, has_key=has_key), tempfile.TemporaryDirectory() as directory:
                    output = Path(directory) / "output"
                    result = subprocess.run(["bash", "-e", "-c", shell], capture_output=True, text=True,
                        env={**os.environ, "GITHUB_OUTPUT": str(output),
                             "HAS_APP_ID": has_id, "HAS_APP_PRIVATE_KEY": has_key})
                    self.assertEqual(0, result.returncode, result.stderr)
                    present = has_id == has_key == "true"
                    self.assertEqual(f"available={'true' if present else 'false'}\n", output.read_text())
                    if not present:
                        self.assertIn("::notice", result.stdout)
                        self.assertIn("SIRIX_BOT_APP_ID", result.stdout)
                        self.assertIn("SIRIX_BOT_PRIVATE_KEY", result.stdout)
            token_step = text.split("- name: Mint site deployment token", 1)[1].split("      - name:", 1)[0]
            self.assertIn("if: steps.publish.outputs.published == 'true' && steps.site-credentials.outputs.available == 'true'", token_step)
            self.assertRegex(token_step, r"uses: actions/create-github-app-token@[0-9a-f]{40}")
            self.assertIn("app-id: ${{ secrets.SIRIX_BOT_APP_ID }}", token_step)
            self.assertIn("private-key: ${{ secrets.SIRIX_BOT_PRIVATE_KEY }}", token_step)
            self.assertEqual(["owner: sirixdb"], re.findall(r"owner: [^\n]+", token_step))
            self.assertEqual(["repositories: sirixdb.github.io"], re.findall(r"repositories: [^\n]+", token_step))
            self.assertNotIn("skip-token-revoke: true", token_step)
            self.assertEqual(["permission-actions: write"], re.findall(r"permission-[^\n]+", token_step))
            deploy_step = text.split("- name: Deploy the dashboard to sirix.io", 1)[1].split("      - name:", 1)[0]
            self.assertIn("if: steps.publish.outputs.published == 'true' && steps.site-credentials.outputs.available == 'true'", deploy_step)
            self.assertIn("SIRIX_BOT_SITE_TOKEN: ${{ steps.site-token.outputs.token }}", deploy_step)

    def test_the_catch_up_runs_six_hours_apart_and_publishes_only_from_the_canonical_repository(self) -> None:
        minute, hours = self.catch_up_hours()
        # Gaps of at most six hours around the clock: thirteen and a half reserved hours (and the margin)
        # can never hold all of them, whatever delay shifts them all.
        gaps = [(later - earlier) % 24 for earlier, later in zip(hours, [*hours[1:], hours[0]])]
        self.assertLessEqual(max(gaps), 6, hours)
        evening = [hour for hour in hours if not any(
            is_reserved(datetime.datetime.combine(day, datetime.time(hour, minute), UTC))
            for day in (datetime.date(2026, 1, 14), datetime.date(2026, 7, 15)))]  # fmt: skip
        self.assertTrue(evening, "one run on time is after the window closes in winter and summer")
        text = CATCH_UP.read_text(encoding="utf-8")
        self.assertNotIn("pull_request", text)
        self.assertIn("if: github.repository == 'sirixdb/sirix'", text)
        self.assertIn("persist-credentials: false", text)
        for command in ("push-data", "push-pages", "dispatch-site"):
            self.assertRegex(text, rf"{command}[\s\S]*?--canonical")
        self.assertNotIn("nightly_run.py", text)  # it measures nothing

    def test_the_cron_does_not_fire_at_the_top_of_the_hour(self) -> None:
        # GitHub delays scheduled runs most at the top of the hour.
        self.assertNotIn(self.minute, (0, 30))

    def test_the_workflow_cannot_run_for_a_pull_request_and_publishes_only_from_the_canonical_repository(self) -> None:
        self.assertNotIn("pull_request", self.text)
        self.assertIn("if: github.repository == 'sirixdb/sirix'", self.text)
        self.assertIn("persist-credentials: false", self.text)
        for command in ("push-data", "push-pages"):
            self.assertRegex(self.text, rf"{command}[\s\S]*?--canonical")
        self.assertRegex(self.text, r"nightly_window\.py\" check --margin-minutes \d+ --canonical")

    def test_every_action_is_pinned_to_a_commit(self) -> None:
        for text in (self.text, CATCH_UP.read_text(encoding="utf-8")):
            for line in text.splitlines():
                match = re.match(r"\s*uses:\s*(\S+)", line)
                if match:
                    self.assertRegex(match.group(1), r"@[0-9a-f]{40}$", line)

    def test_nothing_is_fetched_from_a_third_party_service(self) -> None:
        for text in (self.text, CATCH_UP.read_text(encoding="utf-8")):
            hosts = set(re.findall(r"https?://([^/\s\"')]+)", text))
            self.assertLessEqual(hosts, {"github.com", "sirix.io"})


if __name__ == "__main__":
    unittest.main()
