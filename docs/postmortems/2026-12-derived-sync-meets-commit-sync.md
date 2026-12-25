# Bug: The derived maintainer's sync lands inside a user commit's sync

- Fix / issue: [issue 1568](https://github.com/sirixdb/sirix/issues/1568);
  [TXN-617](../../spec/TXN-transactions-durability.md#txn-617--derived-maintenance-yields-to-commits-in-progress).
- Symptom: Under back-to-back commits the sync of some commits takes 7 to 8 ms instead of 1 to 2 ms,
  as reported in the issue. Those are the commits whose sync overlaps a sync of the hidden
  `<name>$derived` resource.
- Trigger: A resource with a temporal aggregate, and commits that follow each other faster than the
  maintainer publishes them. A commit wakes the maintainer; its derived commit takes about as long as
  the next user commit needs to reach its sync, so the two meet.
- Root cause: `DerivedIndexMaintainer.publishBatch`, `fold` and `rewindToFrontier` started their
  durable step as soon as their pages were ready. The maintainer and the commits share one disk, one
  file-system journal and one database, but nothing told the maintainer that a commit was on its way
  to its sync. Work that can wait and work that a user waits for competed as equals.
- Why tests missed it: Every test of the maintainer asserts what it publishes, or that a commit does
  not wait for it. None asserted when it syncs relative to a commit, and the budgets count the syncs
  of a commit, not what runs beside them.
- Regression test: `DerivedMaintenanceYieldTest`, which holds the syncs of real commits and asserts
  the order of events. `./gradlew :sirix-core:test --tests
  'io.sirix.index.aggregate.DerivedMaintenanceYieldTest'`. Without the fix 25 of its 30 cases fail
  because a derived sync starts while the commit is held in its own; the other 5 state behaviour that
  the fix had to keep.
- Lesson: Background work that syncs must give way to a commit in progress, and a test must order the
  two with held syncs rather than with a clock. See [LESSONS.md](../LESSONS.md).

## What was measured

A program commits in a loop (5000 rows, 200 changed per commit) while the maintainer publishes, and
the `jdk.FileForce` events of a flight recording give every sync. The container's disk is virtual and
is not the machine of the issue, so only shares and ratios are reported, from three alternating runs
of 300 commits with one writer and two of 360 with three writers.

| | main | with TXN-617 | idle pause (alternative 3) |
|---|---|---|---|
| commits hit by a derived sync, 1 writer | 24 to 28% | 2 to 3% | 1% |
| commits hit by a derived sync, 3 writers | 30 to 42% | 5% | 6 to 8% |
| lag at commit in revisions, 1 writer, p50 / max | 1 / 4 | 2 / 4 | 6 / 11 |
| lag at commit in revisions, 3 writers, p50 / max | 2 / 6 | 3 to 4 / 11 | 5 / 16 |
| derived syncs per 300 commits, 1 writer | 924 to 1003 | 701 to 755 | 173 to 194 |

On main a sync that overlapped a derived one took 1.5 to 2.4 times as long on average as one that
did not. The mean sync time per commit did **not** change measurably in the container: a sync is too
cheap there for the overlap to show in the sum. Whether the commits of the issue get faster needs the
paired timing on a machine with a real disk.

With a pause of 15 ms between commits, or with 2000 of 20000 rows changed per commit, no commit was
hit on main either: the maintainer had finished before the next sync.

## Alternatives

| | Lag under constant load | Several databases on one disk | Shutdown | Verdict |
|---|---|---|---|---|
| 1. Wait for the commits in progress, and for no later one | grows by the rest of the commits found; at 8 pending revisions the maintainer stops waiting | each database yields to its own commits only | the wait ends at once | chosen |
| 2. Join the next foreground sync | a publication becomes durable only with a later commit; after the last one a timer is needed | as 1 | the unsynced publication needs a sync of its own | rejected |
| 3. A pause or rate that depends on the commits | the full pause for every step, because constant load never leaves a gap | as 1 | the pause must be interruptible | rejected |
| 4. A lock that both sides take | none | as 1 | none | rejected |
| 5. Publish derived commits without a sync | none | the write-back still happens, at a time nobody controls | needs a sync at close | rejected |

1. **Wait for the commits in progress.** A commit announces itself with one counter increment and one
   decrement. The maintainer closes the current count, so later commits go to another one, and waits
   for the closed count to reach zero. Back-to-back commits cannot starve it, no clock is involved,
   and neither side's syncs change.
2. **Join the next foreground sync.** There is no call that syncs the files of two resources at
   once. A derived commit syncs its data before it publishes its beacon, so it would need two
   foreground syncs, or the foreground commit would pay for the derived data inside its own latency,
   which is the fault being fixed.
3. **A pause or rate.** The prototype waited until the database had been idle for 5 ms, for at most
   50 ms. It hit about as few commits as alternative 1 and tripled the lag, and both numbers are
   guesses about a disk.
4. **A lock.** The maintainer would never sync during a commit, but a commit that arrives during a
   derived sync would wait for all of it. Commits must not wait for derived maintenance.
5. **No sync.** It changes which states a crash can leave behind, and with them the recovery argument
   of the derived resource.

## What remains

A commit that announces itself after a derived commit has started can still meet its syncs, because a
commit never waits. These are the 2 to 5% above. The announcement comes before the commit's index
maintenance and not at its page write for this reason: the later point left 9 to 13% of the commits
hit with one writer, because the derived commit had started while the user commit was still
maintaining its indexes.
