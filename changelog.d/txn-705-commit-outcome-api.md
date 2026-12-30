---
section: Added
---
- **The outcome of a commit whose durability is unknown can be resolved.**
  `CommitOutcomeUnknownException` carries the database, the resource, the candidate revision, its
  commit timestamp and the first failure. `isRefusal()` tells whether the caller's own commit is in
  doubt or the operation was refused, and wrote nothing, because of another transaction's commit.
  `CommitOutcomeUnknownException.findIn` finds the exception under a wrapping failure.
  After closing and reopening the database, `ResourceSession.resolveCommitOutcome(revision,
  commitTimestamp)` answers `CommitOutcome.COMMITTED` or `NOT_COMMITTED`, which is what a reader of
  the reopened resource sees; while the resource is still fenced it answers `UNKNOWN`. The
  exception is not a `SirixIOException`, so a handler for ordinary I/O failures does not catch it
  ([JAPI-106](spec/JAPI-java-api.md#japi-106--errors-preserve-outcome-distinctions),
  [TXN-705](spec/TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry)).
