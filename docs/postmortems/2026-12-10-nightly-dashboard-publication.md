# Bug: a recorded nightly query workload did not reach the dashboard

- Fix / issue: CONV-303 (append-only ledger) and CONV-304 (Dashboard and Window).
- Symptom: the first night with the JSONBench and ClickBench query legs had latest night 2026-12-10
  in its artifact, but the ledger and dashboard ended on 2026-12-09.
- Trigger: [nightly run 48508354379](https://github.com/sirixdb/sirix/actions/runs/48508354379)
  on main finished recording at 10:02 UTC on Thursday, 2026-12-10. This was inside the reserved
  Berlin weekday window. The gather step had downloaded thirteen prior artifacts and merged zero
  nights; this was not a collision. The 01:08 UTC dashboard came from
  [deferred run 48445677731](https://github.com/sirixdb/sirix/actions/runs/48445677731), which
  had merged the previous night's artifact before the new run started.
- Root cause: the guard correctly returned 3, so the publish step wrote `published=false`, warned,
  and did not call either push. The deploy condition correctly skipped. The artifact
  `nightly-2026-12-10` was uploaded and held the full night. The deferred publisher's actual
  scheduled starts were far apart (Dec 9 07:08 and Dec 10 01:07 UTC); none had started again by
  Dec 10 15:41 UTC. The schedule, not the guard or night identity, was the failed assumption.
  Additionally, the deferred publisher decided whether to publish solely by the number of gathered
  runs. If a push of the ledger succeeded but the dashboard push failed, a later retry would
  gather zero and skip the dashboard forever until another night was recorded. The prior
  successful dashboard push also logged that `SIRIXDB_IO_DISPATCH_TOKEN` was missing; the site
  could only pick up the dashboard on its own schedule. The maintainer chose the existing
  sirix-bot App for deployment instead of a personal token: the installation token is minted
  only after publication and restricted to the website repository and Actions write. The
  website dispatch requires the installation to be granted Actions write; missing App secrets
  remain a non-failing notice so that publication itself is not lost.
- Why tests missed it: the simulated scheduler gave every attempt exactly the same delay and
  did not drop starts. It did not model partial publication or setup crossing the next daily
  firing before the night name was evaluated. A deterministic schedule is not a delivery guarantee.
- Regression test: `test_nightly_window.py` tests the hourly retry with a dropped attempt,
  creation-based naming across a cron boundary, refusal versus errors in the actual publish shell,
  and decision gating, including the four App credential presence combinations and the website-only
  token scope. `test_nightly_publish.py` `PublicationDecisionTest` checks absent, matching
  and stale dashboard digests, empty history, an interrupted publish and an explicit retry. These
  fail against the unmodified publication path; they pass with the fix.
- Lesson: protect the reservation, but make retries cover the entire transaction, not just the part
  that appends history. Model independently delayed and dropped scheduler events; treat a step
  marked successful as evidence of a push only when the step reports that it actually pushed.
  See [LESSONS.md](../LESSONS.md) and the [fragment convention](../../changelog.d/README.md).
