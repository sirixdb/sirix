#!/usr/bin/env python3
"""Store the nightly tier's history and dashboard on branches of the repository, outside the window.

    nightly_publish.py pull-data  --remote URL [--branch nightly-data] --dest FILE
    nightly_publish.py push-data  --remote URL [--branch nightly-data] --ledger FILE --night YYYY-MM-DD
                                  --canonical OWNER/NAME
    nightly_publish.py push-pages --remote URL [--branch gh-pages] --site DIR --ledger FILE --canonical OWNER/NAME
    nightly_publish.py publication-needed --remote URL [--branch gh-pages] --ledger FILE [--force]
    nightly_publish.py gather-pending --ledger FILE --pending DIR
    nightly_publish.py dispatch-site --repository OWNER/NAME --workflow FILE --ref BRANCH --canonical OWNER/NAME

`nightly-data` holds one file, `ledger.jsonl`: the results ledger of CONV-303, append-only, one
commit per night, so the history outlives any workflow artifact. `gh-pages` holds the generated
dashboard as a single commit that every night replaces, including the SHA-256 of the ledger it
represents; it is a build product, not a history.

Publishing is something public, so it is judged here, in the code that does it:

    * `push-data` and `push-pages` refuse inside the reserved weekday window (nightly_window.py),
      and when the push could not finish before it starts;
    * they refuse outside a scheduled or dispatched run of the default branch of the canonical
      repository, so a fork or a topic branch publishes nothing;
    * `push-data` refuses a ledger that is not an append-only extension of the one on the branch
      (CONV-303: a writer MUST only append and MUST NOT rewrite or remove a line);
    * a token is passed to git as an HTTP header for the one command, never stored in a config file.

A night whose publication the window refused is not lost (CONV-304 Window). Its rows stay in the
ledger file of that run's artifact, and every later run downloads the artifacts of the earlier
nightly runs and merges what the data branch lacks (`gather-pending`) before it records or
publishes, so the rows travel on in each later artifact until a run in an open hour publishes them.
`nightly-publish.yml` retries hourly without measuring anything. It compares the exact
ledger digest with the dashboard's marker, so a push of the ledger followed by a failed push of
the dashboard is retried even when no artifact adds new rows.

`dispatch-site` starts the deployment of the organisation site that serves the dashboard
(sirix.io/dashboard), right after the Pages branch moved, with the short-lived installation token in
SIRIX_BOT_SITE_TOKEN. Without that token it says so and does nothing; it is guarded by the
window like every other public step.

Standard library and the `git` command line tool.
"""

from __future__ import annotations

import argparse
import base64
import datetime
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "common"))

import bench_ledger  # noqa: E402
import nightly_window  # noqa: E402

DATA_BRANCH = "nightly-data"
PAGES_BRANCH = "gh-pages"
LEDGER_NAME = "ledger.jsonl"
LEDGER_DIGEST = "ledger.sha256"
MARGIN = datetime.timedelta(minutes=20)  # a push that starts now must also be over before the window opens
IDENTITY = ("github-actions[bot]", "41898282+github-actions[bot]@users.noreply.github.com")
DATA_README = """# Nightly benchmark data

`ledger.jsonl` is the results ledger of the nightly benchmark tier
(spec/CONV-conventions.md, CONV-303): JSON Lines, append-only, one commit per recorded night.
The nightly workflows on `main` are its only writers. Do not edit it by hand.
"""


class PublishError(RuntimeError):
    """A publication was refused or git failed."""


def _git(arguments: Sequence[str], cwd: Path | None = None, token: str | None = None) -> str:
    command = ["git"]
    if token:
        header = base64.b64encode(f"x-access-token:{token}".encode()).decode()
        command += ["-c", f"http.extraheader=AUTHORIZATION: basic {header}"]
    result = subprocess.run(
        [*command, *arguments], cwd=cwd, capture_output=True, text=True, check=False,
        env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
    )  # fmt: skip
    if result.returncode != 0:
        raise PublishError(f"git {' '.join(arguments[:2])} failed: {(result.stderr or result.stdout).strip()[-400:]}")
    return result.stdout


def _has_branch(remote: str, branch: str, token: str | None) -> bool:
    return bool(_git(["ls-remote", "--heads", remote, f"refs/heads/{branch}"], token=token).strip())


def _guard(now: datetime.datetime | None, what: str) -> None:
    allowed, reason = nightly_window.verdict(now or datetime.datetime.now(datetime.timezone.utc), margin=MARGIN)
    if not allowed:
        raise PublishError(f"{what} refused: {reason}")


def pull_data(remote: str, branch: str, dest: Path, *, token: str | None = None) -> bool:
    """Write the branch's ledger to `dest`; an empty file when the branch does not exist yet. True if it did."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    if not _has_branch(remote, branch, token):
        dest.write_text("", encoding="utf-8")
        return False
    with tempfile.TemporaryDirectory() as work:
        _git(["clone", "--quiet", "--depth", "1", "--branch", branch, remote, work], token=token)
        shutil.copyfile(Path(work) / LEDGER_NAME, dest)
    return True


def _commit_all(work: Path, message: str) -> bool:
    _git(["add", "--all"], cwd=work)
    if not _git(["status", "--porcelain"], cwd=work).strip():
        return False
    _git(
        ["-c", f"user.name={IDENTITY[0]}", "-c", f"user.email={IDENTITY[1]}", "commit", "--quiet", "-m", message],
        cwd=work,
    )
    return True


def push_data(
    remote: str,
    branch: str,
    ledger: Path,
    night: str,
    *,
    token: str | None = None,
    now: datetime.datetime | None = None,
) -> bool:
    """Commit the ledger to the data branch if it grew. False when there is nothing new to store."""
    _guard(now, "publishing the ledger")
    if not ledger.is_file():
        raise PublishError(f"{ledger} is not a ledger file")
    new = ledger.read_bytes()
    with tempfile.TemporaryDirectory() as directory:
        work = Path(directory) / "data"
        if _has_branch(remote, branch, token):
            _git(["clone", "--quiet", "--branch", branch, remote, str(work)], token=token)
            old = (work / LEDGER_NAME).read_bytes()
            if not new.startswith(old):
                raise PublishError(
                    "the ledger is not an append-only extension of the one on the branch: "
                    "a ledger line may be added, never rewritten or removed (CONV-303)"
                )
        else:
            work.mkdir()
            _git(["init", "--quiet", "--initial-branch", branch], cwd=work)
            _git(["remote", "add", "origin", remote], cwd=work)
            (work / "README.md").write_text(DATA_README, encoding="utf-8")
        (work / LEDGER_NAME).write_bytes(new)
        if not _commit_all(work, f"nightly: ledger of {night}"):
            return False
        _guard(now, "pushing the ledger")  # the clock may have moved on while git cloned and committed
        _git(["push", "--quiet", "origin", f"HEAD:refs/heads/{branch}"], cwd=work, token=token)
    return True


def _ledger_digest(ledger: Path) -> str:
    if not ledger.is_file():
        raise PublishError(f"{ledger} is not a ledger file")
    with ledger.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def publication_needed(
    remote: str, branch: str, ledger: Path, *, force: bool = False, token: str | None = None
) -> bool:
    """Does the dashboard lack the exact ledger being published? This check never writes remotely."""
    digest = _ledger_digest(ledger)
    if not ledger.stat().st_size:
        return False
    if force or not _has_branch(remote, branch, token):
        return True
    with tempfile.TemporaryDirectory() as work:
        _git(["clone", "--quiet", "--depth", "1", "--branch", branch, remote, work], token=token)
        marker = Path(work) / LEDGER_DIGEST
        return not marker.is_file() or marker.read_bytes() != (digest + "\n").encode("ascii")


def push_pages(
    remote: str,
    branch: str,
    site: Path,
    *,
    ledger: Path,
    token: str | None = None,
    now: datetime.datetime | None = None,
) -> None:
    """Replace the Pages branch by one commit holding exactly the generated site."""
    _guard(now, "publishing the dashboard")
    if not (site / "index.html").is_file():
        raise PublishError(f"{site} holds no index.html")
    with tempfile.TemporaryDirectory() as directory:
        work = Path(directory) / "pages"
        shutil.copytree(site, work)
        (work / LEDGER_DIGEST).write_text(_ledger_digest(ledger) + "\n", encoding="utf-8")
        _git(["init", "--quiet", "--initial-branch", branch], cwd=work)
        _git(["remote", "add", "origin", remote], cwd=work)
        _commit_all(work, "nightly: dashboard")
        _guard(now, "pushing the dashboard")
        _git(["push", "--quiet", "--force", "origin", f"HEAD:refs/heads/{branch}"], cwd=work, token=token)


def _accepted_nights(rows: Sequence[Mapping[str, Any]]) -> dict[str, str]:
    """Night to run for every nightly run of the rows that has an accepted measurement."""
    with_values = {row["run"] for row in rows if row["kind"] == "measurement" and row["accepted"]}
    return {
        row["night"]: row["run"]
        for row in rows
        if row["kind"] == "run" and row["tier"] == "nightly" and row["run"] in with_values
    }


def merge_pending(ledger: Path, pending: Sequence[Path]) -> tuple[list[str], list[str]]:
    """Append to `ledger` every nightly run that a pending ledger holds and `ledger` lacks.

    A pending ledger is the ledger file of an earlier run's artifact: the data branch as that run
    pulled it plus what the run recorded. A run is merged whole, in the order of its identifier (its
    UTC start), and only by appending (CONV-303). A run whose night the ledger already holds with
    accepted measurements from another run is skipped and named, because two runs of one night make
    the trend analysis fail (CONV-304). Returns (merged nights, notes on skipped runs).
    """
    rows = bench_ledger.read_ledger(ledger) if ledger.is_file() else []
    known = {row["run"] for row in rows}
    held = _accepted_nights(rows)
    candidates: dict[str, list[dict[str, Any]]] = {}
    for path in pending:
        for row in bench_ledger.read_ledger(path):
            if row["run"] not in known:
                candidates.setdefault(row["run"], []).append(row)
    merged, skipped = [], []
    for run in sorted(candidates):
        run_rows = _unique(candidates[run])
        heads = [row for row in run_rows if row["kind"] == "run"]
        if len(heads) != 1 or heads[0]["tier"] != "nightly":
            skipped.append(f"run {run}: not one nightly run row; left out")
            continue
        night = heads[0]["night"]
        if night in held:
            skipped.append(f"run {run}: night {night} is already recorded by run {held[night]}; left out")
            continue
        bench_ledger.append_rows(ledger, [heads[0], *(row for row in run_rows if row["kind"] != "run")])
        held.update(_accepted_nights(run_rows))
        merged.append(night)
    return merged, skipped


def _unique(rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """The rows of one run as several artifacts carry it, each identity once, in first-seen order."""
    seen: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in rows:
        identity = bench_ledger._row_identity(row)  # noqa: SLF001 - one definition of a row's identity
        if identity in seen and seen[identity] != row:
            raise PublishError(f"run {row['run']}: two artifacts disagree about one {row['kind']} row")
        seen.setdefault(identity, row)
    return list(seen.values())


def pending_ledgers(directory: Path) -> list[Path]:
    """Every ledger file below a directory of downloaded artifacts, in a stable order."""
    return sorted(directory.rglob(LEDGER_NAME)) if directory.is_dir() else []


SITE_TOKEN_ENV = "SIRIX_BOT_SITE_TOKEN"
API = "https://api.github.com"


def dispatch_site(
    repository: str,
    workflow: str,
    ref: str,
    *,
    token: str | None,
    now: datetime.datetime | None = None,
    opener: Callable[..., Any] | None = None,
) -> str:
    """Start the site's Pages workflow by a workflow_dispatch event; the outcome as a line for the log.

    Without a token nothing is sent and the line says how to provide one; the run does not fail for it.
    A refused request (an expired token, a missing permission) raises PublishError.
    """
    if not token:
        return (
            f"::notice title=Site not dispatched::{SITE_TOKEN_ENV} is not set, so {repository} was not asked to "
            f"deploy; its own schedule will copy the dashboard later. Configure SIRIX_BOT_APP_ID and "
            f"SIRIX_BOT_PRIVATE_KEY for the sirix-bot App (see the nightly README)."
        )
    _guard(now, f"dispatching {repository}")
    request = urllib.request.Request(
        f"{API}/repos/{repository}/actions/workflows/{workflow}/dispatches",
        data=json.dumps({"ref": ref}).encode("utf-8"),
        method="POST",
        headers={
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {token}",
            "X-GitHub-Api-Version": "2022-11-28",
            "Content-Type": "application/json",
        },
    )
    try:
        with (opener or urllib.request.urlopen)(request, timeout=30) as response:
            status = response.status
    except urllib.error.HTTPError as error:
        raise PublishError(f"dispatching {repository} {workflow} failed: HTTP {error.code} {error.reason}") from error
    except urllib.error.URLError as error:
        raise PublishError(f"dispatching {repository} {workflow} failed: {error.reason}") from error
    if status != 204:
        raise PublishError(f"dispatching {repository} {workflow} failed: HTTP {status}, expected 204")
    return f"dispatched {repository} {workflow} on {ref}"


def _token(environment: Mapping[str, str]) -> str | None:
    return environment.get("NIGHTLY_PUSH_TOKEN") or None


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Publish the nightly ledger and dashboard to branches.")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("pull-data", "push-data", "push-pages"):
        command = commands.add_parser(name)
        command.add_argument("--remote", required=True)
        command.add_argument("--branch", default=PAGES_BRANCH if name == "push-pages" else DATA_BRANCH)
        command.add_argument("--now", help="ISO 8601 instant with offset, for tests")
    commands.choices["pull-data"].add_argument("--dest", required=True, type=Path)
    commands.choices["push-data"].add_argument("--ledger", required=True, type=Path)
    commands.choices["push-data"].add_argument("--night", required=True)
    commands.choices["push-pages"].add_argument("--site", required=True, type=Path)
    commands.choices["push-pages"].add_argument("--ledger", required=True, type=Path)
    needed = commands.add_parser("publication-needed")
    needed.add_argument("--remote", required=True)
    needed.add_argument("--branch", default=PAGES_BRANCH)
    needed.add_argument("--ledger", required=True, type=Path)
    needed.add_argument("--force", action="store_true")
    gather = commands.add_parser("gather-pending")
    gather.add_argument("--ledger", required=True, type=Path)
    gather.add_argument("--pending", required=True, type=Path, help="a directory of downloaded nightly artifacts")
    site = commands.add_parser("dispatch-site")
    site.add_argument("--repository", required=True, metavar="OWNER/NAME")
    site.add_argument("--workflow", required=True)
    site.add_argument("--ref", required=True)
    site.add_argument("--now", help="ISO 8601 instant with offset, for tests")
    for name in ("push-data", "push-pages", "dispatch-site"):
        commands.choices[name].add_argument("--canonical", required=True, metavar="OWNER/NAME")
    args = parser.parse_args(argv)
    token = _token(os.environ)
    try:
        now = datetime.datetime.fromisoformat(args.now) if getattr(args, "now", None) else None
        if args.command == "gather-pending":
            merged, skipped = merge_pending(args.ledger, pending_ledgers(args.pending))
            for note in skipped:
                print(f"::warning title=Pending run left out::{note}")
            print(f"merged {len(merged)} pending night(s){': ' + ', '.join(merged) if merged else ''}")
            return 0
        if args.command == "publication-needed":
            print("true" if publication_needed(
                args.remote, args.branch, args.ledger, force=args.force, token=token
            ) else "false")
            return 0
        if args.command != "pull-data":
            allowed, reason = nightly_window.publish_context(os.environ, canonical=args.canonical)
            if not allowed:
                raise PublishError(f"refused: {reason}")
        if args.command == "pull-data":
            existed = pull_data(args.remote, args.branch, args.dest, token=token)
            print(f"{'pulled' if existed else 'no such branch; empty ledger at'} {args.dest}")
        elif args.command == "push-data":
            stored = push_data(args.remote, args.branch, args.ledger, args.night, token=token, now=now)
            print(f"ledger pushed to {args.branch}" if stored else "nothing new to store")
        elif args.command == "push-pages":
            push_pages(args.remote, args.branch, args.site, ledger=args.ledger, token=token, now=now)
            print(f"dashboard pushed to {args.branch}")
        else:
            print(
                dispatch_site(
                    args.repository, args.workflow, args.ref, token=os.environ.get(SITE_TOKEN_ENV) or None, now=now
                )
            )
    except (PublishError, bench_ledger.LedgerError, nightly_window.WindowError, ValueError, OSError) as error:
        print(f"nightly_publish.py: {error}", file=sys.stderr)
        return nightly_window.REFUSED if "refused: " in str(error) else 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
