# Bug: recovery kept revision records that only the page cache held

- Fix / issue: finding 4 of [the model-checking report](../model-checking/bug-report.md),
  [TXN-705](../../spec/TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry)
  clause 5, [FMT-106](../../spec/FMT-disk-format.md#fmt-106--revision-record-tail-log).
- Symptom: after a power failure the resource did not open, or an old acknowledged revision could not be
  read: its record in `sirix.revisions` was zero.
- Trigger: a record is written without a force; a copy in the tail log of the beacons protects it until 16
  later commits have used its place. The commit that needs the place forces the file first. That
  force fails. Linux then marks the pages clean, although the device does not hold them. The database is
  closed and opened again, recovery accepts the last revision and the store commits on. The next
  force of the file succeeds and covers nothing, the copies leave the tail log, and the power fails.
- Root cause: after a failed force, what is read is no evidence of what is stored. Recovery knew
  this for the beacons and wrote them again. For the records it asked whether they read as intact,
  and they did.
- Why tests missed it: the test of recovery after failed barriers stored four revisions, so no record ever left the
  tail log, and that test lost the pages of the beacons only.
- Regression test: `RevisionRecordsAfterFailedForceTest` failed on the code before (a record of
  zeros). `FailedRecoveryConformanceTest` now also fails the new force of the recovery, once with the bytes kept and
  once with them lost, and then the power.
- Siblings: the superblock of the revisions file is covered by the same force and is written again with the
  records. The pages of a revision need nothing: a beacon is written only after their force
  succeeded.
- Found later, the same loss without a commit: closing the storage forces what no commit has forced. If
  that force failed, the close logged a warning and left no marker, so the next writer ran no recovery, and
  17 commits and a power failure later revision 113 could not be read. The repair had assumed that a missing
  marker means that the power had failed and the cache was gone. The close now leaves the marker
  (`RecoveryMarker`). `RevisionRecordsAfterFailedForceTest.recordsOfAForceThatFailedAtTheCloseSurviveTheirEviction`
  failed before. Until the database is reopened a writer is now refused at its admission; before, it was
  admitted and its first commit ended with an unknown outcome. It was found by a test for a surviving mutant that failed every force of a young resource in turn.
- Lesson: see [LESSONS.md](../LESSONS.md): after a failed force, "it reads as intact" proves nothing.
