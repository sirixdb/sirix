# Findings, ordered by harm

Every finding has a test that failed on the code before its repair. All are repaired and all tests run in the default build:
see [Repaired](README.md#repaired). Scenario, harm and "smallest repair" are kept as they were written with the
finding; "Repair" says what was built where that differs.
"On main" was checked at `266721b0` with the same test files.
[findings.json](findings.json) is the same list for tools.

## 1. A reader that is late for a truncation makes the next commit store removed records (repaired)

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
- **Repair.** Both, without either price. Opening a reader compares one volatile reference and takes nothing. The keys already
  held the id of the resource; that id now changes with a truncation, so no key and no lookup grew.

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

## 3. A process that dies in a truncation leaves a store that the next commit can destroy (repaired)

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

## 4. A failed force of the revisions file loses records that recovery does not write again (repaired)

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
- **Repair.** As proposed. Each record is written whole from what the file or the ring holds, so a second crash in that
  recovery leaves a file from which the next recovery does the same again. Records that only an older force could prove
  are not in the ring any more, and a record leaves the ring only after a force that succeeded.
- **Found later, not by the model.** The same loss follows a force that fails when the storage is closed: no commit
  reports it, and the close left no marker, so the next writer ran no recovery. The close now leaves the marker.
  `RevisionRecordsAfterFailedForceTest.recordsOfAForceThatFailedAtTheCloseSurviveTheirEviction` failed before.

## 5. A truncation with one whole beacon (repaired)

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

## 7. A parallel bulk import on a transaction that commits by itself (repaired)

- **Scenario.** `ParallelBulkJsonImporter` keeps the storage writer it began with. After the first automatic commit that writer is
  closed.
- **Test.** `ParallelBulkImportAutoCommitTest.anImportKeepsEveryRecordAcrossItsOwnCommits` with `KEEP_OPEN` and
  `KEEP_OPEN_ASYNC_COMMIT`.
- **Requirement.** TXN-302.
- **Harm.** Low: the import always fails, with an internal error (`Transaction is already closed!`). The model allowed
  a silent loss; the real code never showed one.
- **On main.** Yes, the test fails in the same way.
- **Smallest repair.** Refuse the combination before the import starts, with a message that says so.
- **Repair.** The import works: automatic commits wait until its last record is in (TXN-309).

## 8. Early pages of the next revision lie on a revision that is still hardened (repaired)

- **Scenario.** Revision N is synced in the background. The next revision begins where the last durable one ends, which is
  the start of N. An importer hands long values to the storage writer before the commit, and those are
  written at once, over the pages of N. N is then acknowledged and cannot be read. It was hypothesis H4.
- **Test.** `SuccessorOfHardeningCommitTest`. Without the repair, 291 writes land on the revision during its sync.
- **Requirements.** TXN-703, TXN-302.
- **Harm.** An acknowledged revision is lost, silently until somebody reads it. It needs `KEEP_OPEN_ASYNC_COMMIT` and a parallel
  import with more than 64 MiB of long values.
- **On main.** Not run there.
- **Repair.** The storage writer keeps such a page in memory while N is synced. It asks once per revision, before
  the first early page.

## 9. A revertTo that fails half way (repaired)

- **Scenario.** `revertTo` closes its page writer, and a read then fails while it opens the old revision. The transaction
  still looks usable. The next `commit` ends in `AssertionError`. It was hypothesis H7.
- **Test.** `FailedRevertConformanceTest` lets each read of a revert fail in turn, for JSON and XML.
- **Requirement.** TXN-403.
- **Harm.** An internal error in place of a message. No loss of a committed revision was seen; what a commit after a
  later failure would store is not known.
- **On main.** Not run there.
- **Repair.** The transaction can only be rolled back afterwards, as after a failed rollback.

## 10. The path summary of a reissued revision counts the removed one (repaired)

Not found by a model: the session that repaired the path summary saw it in random histories and asked for it.

- **Scenario.** Somebody reads the path summary of revision 3. The resource is truncated to revision 2, and a commit takes the
  number 3 again. The summary of the new revision 3 still counts the records of the removed one, until the
  process ends or the cache lets go of it. The document and the store are right.
- **Second way.** A thread loads the summary of revision 3 while its session is closed and another thread truncates. It
  puts the summary into the cache after the truncation has emptied it.
- **Test.** `PathSummaryAfterTruncationPropertyTest`: random histories next to a list of rows, for JSON and XML and
  every versioning type. `TruncationAgainstOpeningReaderTest.aPathSummaryLoadedForAClosedSessionAnswersForNoReissuedRevision`
  for the second way.
- **Requirement.** TXN-404.
- **Harm.** Wrong counts and wrong paths. A query that matches paths against the summary can miss records. Nothing is lost.
- **On main.** By reading: `clearCachesForResource` there does not drop path summaries. Not run there.
- **Repair.** It is the admission fault of finding 1, so it needed no code of its own. Commit `60cd898f1` drops the
  summaries in a truncation, which closes the first way. The cache identity of finding 1 closes the second one.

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
| H4, H7 | Confirmed: findings 8 and 9 |
| A `revertTo` copies content of a removed revision | The same cause as finding 1 and closed by its repair: `TruncationAgainstOpeningReaderTest.aRevertCopiesTheReissuedRevision` |
| H8 | No violation |
