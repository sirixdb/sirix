# Findings, ordered by harm

Every finding has a test that fails on the unchanged code. The tests are off in the default build
(`@EnabledIfEnvironmentVariable`, `SIRIX_OPEN_FAULTS=true` turns them on); the [README](README.md)
gives the command and the reason. Each repair below is the proposal made with the finding. Findings 2 and 6 and the
known hang are repaired and their tests are on: see [Repaired](README.md#repaired).
"On main" was checked at `266721b0` with the same test files.
[findings.json](findings.json) is the same list for tools.

## 1. A reader that is late for a truncation makes the next commit store removed records

- **Scenario.** A thread opens revision 2. It has read a page of records from the file but not yet put it
  into the page cache. Another thread truncates to revision 1, which empties the cache, and ends. Now the
  late page enters the cache. A commit issues revision 2 again; its page lies at the same place in the file.
  Whoever opens the new revision 2 gets the page of the removed one, without an error. The next commit
  builds on that page and stores it: `[98,11]` instead of `[98,99]`. The acknowledged record 99 is gone from
  revision 3, the removed record 11 is back, and a reopen does not help.
- **If the reader is late with the root instead**, the reissued revision fails with
  `SirixCorruptionException` although the file is sound, until the entry leaves the cache or the process ends.
- **Tests.** `TruncationAgainstOpeningReaderTest.aCommitDoesNotStoreTheRecordsOfTheRemovedRevision`,
  `aReissuedRevisionNeverShowsTheRecordsOfTheRemovedOne`, `aReissuedRevisionNeverAnswersWithTheRemovedOne`.
- **Requirements.** TXN-404 (last sentence: nothing in memory answers for a freed number), TXN-302, VER-101.
- **Harm.** Acknowledged data is lost and wrong answers are given, silently and for good. The pages of old
  and new revision have to begin at the same position, which is the rule for the first page after the cut.
- **Relation to the known gap.** TXN-404 already says that a truncation does not refuse or report open readers. This is
  what follows from it; the text of the gap does not mention that wrong content is stored.
  Two earlier repairs ([projections](../postmortems/projection-cache-after-truncate.md),
  [names](../postmortems/names-cache-after-truncate.md)) empty more caches at the cut; this entry comes after it.
- **On main.** Yes, the same three tests fail; the late root is answered with a `SirixIOException` there.
- **Smallest repair.** Admission of readers and truncation exclude each other: the truncation refuses while
  a reader of a removed revision is open or is being opened, and none is admitted until the caches are
  empty. In `Truncate.tla` (`Fenced`) this removes every violation. It costs one shared acquisition for each
  begin of a reader, not for each read. A generation number in the keys of the caches would also do, but
  touches every lookup.

## 2. A second hardening takes an acknowledged revision back (repaired)

- **Scenario.** A background commit is handed to the common pool. The pool stores the task and then fails
  to start a thread (`OutOfMemoryError`). The writer sees the error and hardens the revision itself. Other
  work starts a pool thread, which finds the stored task and hardens the same revision too. Both succeed. The
  pool thread is descheduled before it publishes. The next writer commits revision 2 and is told so. Then the
  pool thread publishes revision 1: readers see the older one, and the next commit writes revision 2 again.
- **Test.** `CommitThreadLossTest.aLateHardeningDoesNotTakeAnAcknowledgedRevisionBack`.
- **Requirements.** TXN-703, TXN-204, TXN-302.
- **Harm.** An acknowledged revision is overwritten without an error. It needs memory pressure and an unlucky
  schedule.
- **On main.** Yes, the test fails in the same way.
- **Smallest repair.** Whoever hardens claims the task first with a compare-and-set, as
  `NodeStorageEngineWriter.cancelEnqueuedAsyncSnapshotWrite` does for the flush. `Pipeline.tla` with `Claimed` has no
  violation. `setLastCommittedUberPage` could also refuse to go back outside a truncation.

## 3. A process that dies in a truncation leaves a store that the next commit can destroy

- **Scenario.** The process stops inside `truncateTo` after both beacons were written and before they were
  forced. The machine keeps running. The next process sees the lower revision, needs no recovery, because a truncation leaves no
  marker, and commits. Its new revision record is forced over the old one before the beacons are. Now the
  power fails: the beacons on the device still name the old newest revision, whose record was overwritten.
- **Test.** `InterruptedTruncationFrontierTest.aCommitAfterAKilledTruncationKeepsTheFrontierReadable`.
- **Requirements.** TXN-604, TXN-303, TXN-404.
- **Harm.** The resource cannot be opened; its whole history is out of reach.
- **On main.** Yes, the test fails in the same way.
- **Smallest repair.** Together with finding 5: set the commit marker before the first beacon of a truncation,
  make both beacon slots equal first, and remove the marker at the end. The next writer then recovers and forces the frontier. No
  violation in `Commit.tla` with `TruncRepair`. It costs one or two forces for a truncation and nothing for a commit.

## 4. A failed force of the revisions file loses records that recovery does not write again

- **Scenario.** A commit has to force `sirix.revisions`, because its ring entry is about to be reused, and
  that force fails. The kernel may drop the changed pages and call them clean. The database is reopened and recovery
  runs, but it does not write those records again. They live only in the ring; sixteen commits later the ring has
  moved on. After a power failure the records are missing.
- **Test.** `RevisionRecordsAfterFailedForceTest.recordsOfAFailedForceSurviveTheirEvictionFromTheTailLog`.
- **Requirements.** TXN-705 (clause 5), TXN-302, TXN-204, FMT-106.
- **Harm.** The resource cannot be opened (`Corrupt or missing revisions record for revision 113`). It needs a failed
  force and a later power failure. A record page that is still being filled is written again as a whole, so by
  calculation (16 records in the ring, 128 to a page of 4 KiB) about one such force in eight does harm.
- **On main.** Yes, the test fails in the same way.
- **Smallest repair.** Recovery writes the records that the ring still holds again and forces them, before it
  settles the frontier. No violation in `Commit.tla` with `RecordRepair`. It costs a recovery at most 16 records
  and one force.

## 5. A truncation with one whole beacon

- **Scenario.** One beacon is torn or older after an earlier power failure. An explicit truncation writes
  both beacons under one force. If the power fails there, the only good beacon can be torn as well, or the store opens at
  a revision that is neither the target nor the newest.
- **Tests.** `InterruptedTruncationFrontierTest.aTruncationKeepsAWholeBeacon`, `aTornTruncationLeavesNoThirdHistory`.
- **Requirements.** TXN-604, TXN-404.
- **Harm.** The resource cannot be opened, or acknowledged revisions above a third one are gone. It needs two power failures
  and a truncation as the first change after the first of them.
- **On main.** Yes, both tests fail in the same way.
- **Smallest repair.** As for finding 3.

## 6. A lost serializer thread keeps the writer for ever (repaired)

- **Scenario.** A thread of the pool that serializes pages for the background flush dies before it takes its
  work. After the stall limit the insert fails, as it should. But the coordinator still waits for the serializer
  without a limit, so rollback and close refuse each time, and the write permit of the resource never returns.
- **Test.** `CommitThreadLossTest.aDeadSerializerDoesNotKeepTheWriter`.
- **Requirements.** TXN-504, TXN-702; progress.
- **Harm.** No data is lost. The resource takes no writer until the process ends.
- **On main.** Yes, the test fails in the same way.
- **Smallest repair.** A coordinator that sees no progress takes the window back with a compare-and-set and
  serializes it itself. No violation in `Flush.tla` with `BoundedJoin`.

## 7. A parallel bulk import on a transaction that commits by itself

- **Scenario.** `ParallelBulkJsonImporter` keeps the storage writer it began with. After the first automatic commit that writer is
  closed.
- **Test.** `ParallelBulkImportAutoCommitTest.anImportKeepsEveryRecordAcrossItsOwnCommits` with `KEEP_OPEN` and
  `KEEP_OPEN_ASYNC_COMMIT`.
- **Requirement.** TXN-302.
- **Harm.** Low: the import always fails, with an internal error (`Transaction is already closed!`). The model allowed
  a silent loss; the real code never showed one.
- **On main.** Yes, the test fails in the same way.
- **Smallest repair.** Refuse the combination before the import starts, with a message that says so.

## The known hang, found again (repaired)

`MC_live_worker_dies` finds the known fault: a pool thread dies, and the writer waits for its background
commit without a limit. The model showed a second way into it. After one failed submission the pool still holds the task,
and a pool starts a thread only when its queue was empty, so the background commit of the *next* writer waits for ever too:
`CommitThreadLossTest.aCommitAfterAFailedSubmissionEnds` (TXN-703). It hangs on main too. The claim of finding 2 does not cure this.
What does, in the model, is that a waiting thread claims a task that nobody has taken and runs it itself (`Helped`).

## Hypotheses of the brief that are no findings

| Hypothesis | Outcome |
|---|---|
| H1, the harmless part: the stored task hardens again after the writer was closed | It happens, and the second run fails on the closed writer. No visible harm was found |
| H5, a silent loss of rows | Only in the model; the real import fails first |
| H6, a commit through the writer that truncated | The model shows a gap in the history. The documentation of `truncateTo` forbids the call, so there is no test |
| H4, H7 | Not modelled and not tested |
| H8 | No violation |
